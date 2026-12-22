import type { SubscriptionHandle, SubscriptionMember, SubscriptionHistoryOptions } from "../client/types.cjs";
import type { SubscriptionStore } from "../storage/delivery/SubscriptionStore.js";
import { setTimeout as sleep } from "node:timers/promises";
import {
  DeliveryStoreError,
  type DeliveryQueue,
  type DeliveryStore,
} from "../storage/delivery/DeliveryStore.js";
import logger from "../logger.js";
import { boundedInteger } from "../storage/delivery/configuration.js";
import type {
  CreateQueueRequest,
  EnsureQueueResponse,
  SendMessageRequest,
  SendMessageResponse,
  SendMessageBatchRequest,
  SendMessageBatchResponse,
  ReceiveMessageRequest,
  ReceiveMessageResponse,
  DeleteMessageRequest,
  ChangeMessageVisibilityRequest,
  ChangeMessageVisibilityResponse,
  GetQueueAttributesRequest,
  GetQueueAttributesResponse,
} from "../types/index.js";

interface DiscoveryHint {
  cursor: string;
  /** When a message behind the cursor may be receivable again. */
  revisitAt: number;
  /**
   * False while a pass has found nothing since it started. Such a pass is still
   * crossing a leased prefix; restarting it could keep it there for ever.
   */
  delivering: boolean;
}

/** REST/domain adaptation only. Store transactions remain the sole authority. */
export class DeliveryQueueOperations {
  private readonly shutdownController = new AbortController();
  private readonly receiveController = new AbortController();
  /** Bounded hints prevent a large leased prefix from starving later messages. */
  private readonly discovery = new Map<string, DiscoveryHint>();
  constructor(private readonly store: DeliveryStore) {}

  private signal(
    timeoutMs = 5000,
    external?: AbortSignal,
    receiving = false,
  ): { signal: AbortSignal; close: () => void } {
    const controller = new AbortController();
    const sources = [
      this.shutdownController.signal,
      ...(external ? [external] : []),
      ...(receiving ? [this.receiveController.signal] : []),
    ];
    const abort = () => controller.abort();
    for (const source of sources) {
      if (source.aborted) abort();
      else source.addEventListener("abort", abort, { once: true });
    }
    const timer = setTimeout(abort, timeoutMs);
    timer.unref();
    return {
      signal: controller.signal,
      close: () => {
        clearTimeout(timer);
        for (const source of sources)
          source.removeEventListener("abort", abort);
      },
    };
  }

  private async run<T>(
    operation: (signal: AbortSignal) => Promise<T>,
    timeoutMs?: number,
    external?: AbortSignal,
    receiving = false,
  ): Promise<T> {
    const scope = this.signal(timeoutMs, external, receiving);
    try {
      scope.signal.throwIfAborted();
      return await operation(scope.signal);
    } finally {
      scope.close();
    }
  }

  private async queue(
    name: string,
    signal: AbortSignal,
  ): Promise<DeliveryQueue> {
    const queue = await this.store.getQueue(name, { signal });
    if (!queue) throw new Error(`Queue ${name} does not exist`);
    return queue;
  }

  private subscriptionRun<T>(name: string, operation: (store: SubscriptionStore, queue: DeliveryQueue, signal: AbortSignal) => Promise<T>): Promise<T> {
    return this.run(async signal => {
      if (!this.store.subscriptions) throw new DeliveryStoreError('UnsupportedOperation', 'Storage does not support durable subscriptions');
      return operation(this.store.subscriptions, await this.queue(name, signal), signal);
    });
  }

  inventorySubscriptionHistory(name: string, options: SubscriptionHistoryOptions = {}) {
    return this.subscriptionRun(name, (store, queue, signal) => store.inventoryHistory(queue, { ...options, signal }));
  }
  ensureSubscription(name: string, id: string, startPosition: 'earliest' | 'latest') {
    return this.subscriptionRun(name, (store, queue, signal) => store.ensure(queue, id, startPosition, { signal }));
  }
  getSubscription(name: string, id: string) {
    return this.subscriptionRun(name, (store, queue, signal) => store.get(queue, id, { signal }));
  }
  removeSubscription(name: string, subscription: SubscriptionHandle) {
    return this.subscriptionRun(name, (store, queue, signal) => store.remove(queue, subscription, { signal }));
  }
  joinSubscription(name: string, subscription: SubscriptionHandle, memberId: string, leaseSeconds?: number) {
    return this.subscriptionRun(name, (store, queue, signal) => store.join(queue, subscription, memberId, leaseSeconds, { signal }));
  }
  heartbeatSubscription(name: string, subscription: SubscriptionHandle, member: SubscriptionMember, leaseSeconds?: number) {
    return this.subscriptionRun(name, (store, queue, signal) => store.heartbeat(queue, subscription, member, leaseSeconds, { signal }));
  }
  leaveSubscription(name: string, subscription: SubscriptionHandle, member: SubscriptionMember) {
    return this.subscriptionRun(name, (store, queue, signal) => store.leave(queue, subscription, member, { signal }));
  }
  commitSubscriptionOffset(name: string, subscription: SubscriptionHandle, member: SubscriptionMember, offset: number) {
    return this.subscriptionRun(name, (store, queue, signal) => store.commitOffset(queue, subscription, member, offset, { signal }));
  }

  async ensureQueue(request: CreateQueueRequest): Promise<EnsureQueueResponse> {
    return this.run(async (signal) => {
      const result = await this.store.ensureQueue(
        request.queue_name,
        request.configuration,
        { signal },
      );
      return {
        status: result.created
          ? "created"
          : result.conflicts.length
            ? "conflict"
            : "noop",
        queue_url: `/queues/${request.queue_name}`,
        queue_arn: `arn:message-queue:queue:${request.queue_name}`,
        ...(result.conflicts.length ? { conflicts: result.conflicts } : {}),
      };
    });
  }

  async createQueue(request: CreateQueueRequest) {
    const result = await this.ensureQueue(request);
    if (result.status !== "created")
      throw new Error(`Queue ${request.queue_name} already exists`);
    return { queue_url: result.queue_url!, queue_arn: result.queue_arn! };
  }

  async listQueues(prefix?: string): Promise<string[]> {
    return this.run(async (signal) =>
      (await this.store.listQueues(prefix, { signal })).map(
        (queue) => queue.name,
      ),
    );
  }

  async deleteQueue(name: string): Promise<{ success: boolean }> {
    return this.run(async (signal) => {
      const queue = await this.queue(name, signal);
      if (!(await this.store.deleteQueue(queue, { signal })))
        throw new DeliveryStoreError(
          "StaleQueue",
          "Queue changed during deletion",
        );
      for (const key of this.discovery.keys()) {
        if (key.startsWith(`${queue.generation}:`)) this.discovery.delete(key);
      }
      // The queue is gone for every caller; only its rows remain.
      void this.store
        .cleanupDeletedQueue?.(queue, { signal: this.shutdownController.signal })
        .catch((err) =>
          logger.warn({ err, queue: name }, "Rows of a deleted queue were not all removed"),
        );
      return { success: true };
    });
  }

  async sendMessage(request: SendMessageRequest): Promise<SendMessageResponse> {
    if (
      request.producer_id !== undefined ||
      request.sequence_number !== undefined
    ) {
      throw new DeliveryStoreError(
        "UnsupportedOperation",
        "Delivery v2 producer sequencing is not yet available",
      );
    }
    return this.run(async (signal) => {
      const queue = await this.queue(request.queue_name, signal);
      const sent = await this.store.enqueue(queue, {
        signal,
        body: request.message_body,
        delaySeconds: request.delay_seconds,
        groupId: request.message_group_id,
        dedupId: request.message_deduplication_id,
        attributes: Object.fromEntries(
          Object.entries(request.message_attributes ?? {}).map(
            ([key, value]) => [
              key,
              value.string_value ??
                value.binary_value?.toString("base64") ??
                "",
            ],
          ),
        ),
        systemAttributes: {
          SenderId: "system",
          ...(request.event_name ? { EventName: request.event_name } : {}),
          ...(request.schema_version !== undefined
            ? { SchemaVersion: String(request.schema_version) }
            : {}),
        },
      });
      return {
        message_id: sent.messageId,
        md5_of_message_body: sent.md5,
        ...(queue.configuration.fifo_queue
          ? { sequence_number: sent.sequence }
          : {}),
      };
    });
  }

  async sendMessageBatch(
    request: SendMessageBatchRequest,
  ): Promise<SendMessageBatchResponse> {
    const result: SendMessageBatchResponse = { successful: [], failed: [] };
    for (const entry of request.entries) {
      try {
        result.successful.push({
          id: entry.id,
          ...(await this.sendMessage({
            queue_name: request.queue_name,
            ...entry,
          })),
        });
      } catch (error) {
        const known = error instanceof DeliveryStoreError;
        result.failed.push({
          id: entry.id,
          sender_fault:
            known &&
            error.code !== "Contention" &&
            error.code !== "CorruptState",
          code: known ? error.code : "InternalError",
          message: known ? error.message : "Message could not be committed",
        });
      }
    }
    return result;
  }

  async receiveMessage(
    request: ReceiveMessageRequest,
  ): Promise<ReceiveMessageResponse> {
    if (
      request.consumer_group_id !== undefined ||
      request.receive_request_attempt_id !== undefined
    ) {
      throw new DeliveryStoreError(
        "UnsupportedOperation",
        "Legacy consumer group IDs and receive request deduplication are unavailable for transactional delivery; use an explicit subscription handle",
      );
    }
    if (request.abort_signal?.aborted) return { messages: [] };
    // Includes bounded storage time outside the caller's long-poll interval.
    const wait = boundedInteger(
      request.wait_time_seconds ?? 0,
      0,
      20,
      "wait_time_seconds",
    );
    return this.run(
      async (signal) => {
        const queue = await this.queue(request.queue_name, signal);
        const discoveryKey = `${queue.generation}:${request.subscription?.generation ?? 'default'}`;
        const waitSeconds =
          request.wait_time_seconds ??
          queue.configuration.receive_wait_time_seconds;
        const deadline = Date.now() + waitSeconds * 1000;
        do {
          signal.throwIfAborted();
          const hint = this.discovery.get(discoveryKey);
          const restart = hint?.delivering && hint.revisitAt <= Date.now();
          const page = await this.store.receive(queue, {
            signal,
            maxMessages: request.max_number_of_messages,
            visibilitySeconds: request.visibility_timeout,
            cursor: restart ? undefined : hint?.cursor,
            subscription: request.subscription,
          });
          if (page.cursor) {
            if (this.discovery.size >= 1024)
              this.discovery.delete(this.discovery.keys().next().value!);
            // Another receive may have moved the hint while this one scanned.
            const latest = this.discovery.get(discoveryKey);
            this.discovery.set(discoveryKey, {
              cursor: page.cursor,
              revisitAt: Math.min(
                page.revisitAt ?? Infinity,
                restart ? Infinity : (hint?.revisitAt ?? Infinity),
                latest !== hint ? (latest?.revisitAt ?? Infinity) : Infinity,
              ),
              delivering: page.messages.length > 0,
            });
          } else this.discovery.delete(discoveryKey);
          if (page.messages.length) return { messages: page.messages };
          if (Date.now() >= deadline) return { messages: [] };
          await sleep(
            Math.min(100, Math.max(1, deadline - Date.now())),
            undefined,
            { signal },
          );
        } while (!signal.aborted);
        return { messages: [] };
      },
      (request.wait_time_seconds === undefined ? 20 : wait) * 1000 + 5000,
      request.abort_signal,
      true,
    ).catch((error) => {
      if (
        request.abort_signal?.aborted ||
        this.receiveController.signal.aborted
      )
        return { messages: [] };
      throw error;
    });
  }

  async deleteMessage(
    request: DeleteMessageRequest,
  ): Promise<{ success: boolean }> {
    return this.run(async (signal) => {
      const queue = await this.queue(request.queue_name, signal);
      if (
        !(await this.store.acknowledge(queue, request.receipt_handle, {
          signal,
        }))
      )
        throw new Error("Invalid receipt handle");
      return { success: true };
    });
  }

  async changeMessageVisibility(
    request: ChangeMessageVisibilityRequest,
  ): Promise<ChangeMessageVisibilityResponse> {
    return this.run(async (signal) => {
      const queue = await this.queue(request.queue_name, signal);
      const receipt = await this.store.renew(
        queue,
        request.receipt_handle,
        request.visibility_timeout,
        { signal },
      );
      if (!receipt) throw new Error("Invalid receipt handle");
      // A shortened timeout is due earlier than the scan recorded.
      const dueAt = Date.now() + request.visibility_timeout * 1000;
      for (const [key, hint] of this.discovery) {
        if (key.startsWith(`${queue.generation}:`))
          hint.revisitAt = Math.min(hint.revisitAt, dueAt);
      }
      return { success: true, new_receipt_handle: receipt };
    });
  }

  async getQueueAttributes(
    request: GetQueueAttributesRequest,
  ): Promise<GetQueueAttributesResponse> {
    return this.run(async (signal) => {
      const queue = await this.queue(request.queue_name, signal);
      const counts = await this.store.inspect(queue, { signal });
      return {
        attributes: {
          QueueArn: `arn:message-queue:queue:${queue.name}`,
          ApproximateNumberOfMessages: String(counts.ready),
          ApproximateNumberOfMessagesNotVisible: String(counts.inFlight),
          ApproximateNumberOfMessagesDelayed: String(counts.delayed),
          FifoQueue: String(queue.configuration.fifo_queue),
          VisibilityTimeout: String(
            queue.configuration.visibility_timeout_seconds,
          ),
          MessageRetentionPeriod: String(
            queue.configuration.message_retention_period_seconds,
          ),
          MaximumMessageSize: String(
            queue.configuration.max_message_size_bytes,
          ),
        },
      };
    });
  }

  beginDrain(): void {
    this.receiveController.abort();
  }
  shutdown(): void {
    this.beginDrain();
    this.shutdownController.abort();
    this.discovery.clear();
  }
}

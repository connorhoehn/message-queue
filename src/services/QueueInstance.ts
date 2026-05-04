// QueueInstance — per-queue state wrapper around BatchedQueue

import {
  type BatchedQueue,
  type Envelope,
  type BatchLease,
  wrap,
  InMemoryDedupStore,
  type DedupStore,
  InMemoryDelayedStore,
  type DelayedStore,
  DelayedSweeper,
  InMemoryDeadLetterQueue,
  type DeadLetterQueue,
  InMemoryReplayLog,
  type ReplayLog,
} from 'distributed-core';
import { v4 as uuidv4 } from 'uuid';
import crypto from 'crypto';
import { EventEmitter } from 'events';
import logger from '../logger.js';
import { metricsCollector } from '../api/metrics.js';
import type { SchemaValidator } from './SchemaValidator.js';
import { webhookManager } from './WebhookManager.js';
import type {
  QueueConfiguration,
  Message,
  SendMessageRequest,
  SendMessageResponse,
  SendMessageBatchRequest,
  SendMessageBatchResponse,
  SendMessageBatchResultEntry,
  BatchResultErrorEntry,
  ReceiveMessageRequest,
  ReceiveMessageResponse,
  DeleteMessageRequest,
  DeleteMessageResponse,
  ChangeMessageVisibilityRequest,
  ChangeMessageVisibilityResponse,
  GetQueueAttributesRequest,
  GetQueueAttributesResponse,
  PurgeQueueRequest,
  PurgeQueueResponse,
} from '../types/index.js';

export interface InternalMessage {
  message_id: string;
  body: string;
  attributes: Record<string, string>;
  system_attributes: Record<string, string>;
  md5_of_body: string;
  sent_timestamp: string;
  first_receive_timestamp?: string;
  approximate_receive_count: number;
  message_group_id?: string;
  message_deduplication_id?: string;
  sequence_number?: string;
  priority?: number; // Priority level (1-10, default 5)
}

interface ReceiptHandleEntry {
  lease: BatchLease<InternalMessage>;
  expiresAtMs: number;
}

export class QueueInstance {
  private config: QueueConfiguration;
  private batchedQueue: BatchedQueue<InternalMessage>;
  private receiptHandles: Map<string, ReceiptHandleEntry> = new Map(); // receipt_handle -> {lease, expiresAtMs}
  private sequenceCounter = 0;
  private lastPurgeTimestamp = 0;
  private dedupStore: DedupStore;
  private delayedStore: DelayedStore<InternalMessage>;
  private delayedSweeper: DelayedSweeper<InternalMessage>;
  private deadLetterQueue?: DeadLetterQueue<InternalMessage>;
  private fifoGroupLocks: Map<string, boolean> = new Map(); // group_id -> locked
  private dlqCallback?: (envelope: Envelope<InternalMessage>) => Promise<void>;
  private schemaValidator?: SchemaValidator;
  private messageAvailableEmitter: EventEmitter = new EventEmitter();
  private fifoGroupLockAuditInterval?: NodeJS.Timeout;
  private leaseExpirySweepInterval?: NodeJS.Timeout;
  private retentionSweeperInterval?: NodeJS.Timeout;
  private replayLog: ReplayLog<InternalMessage>;

  constructor(config: QueueConfiguration, batchedQueue: BatchedQueue<InternalMessage>, schemaValidator?: SchemaValidator) {
    this.config = config;
    this.batchedQueue = batchedQueue;
    this.schemaValidator = schemaValidator;
    this.dedupStore = new InMemoryDedupStore();
    this.delayedStore = new InMemoryDelayedStore();
    this.replayLog = new InMemoryReplayLog<InternalMessage>();
    this.delayedSweeper = new DelayedSweeper({
      store: this.delayedStore,
      onPromote: async (env: Envelope<InternalMessage>) => {
        try {
          // Promote to main queue
          await this.batchedQueue.enqueueBatch([env]);
          metricsCollector.incrementDelayedMessagesPromoted();
          // Notify waiting consumers that a message is available
          this.messageAvailableEmitter.emit('message-available');
        } catch (error) {
          // If promotion fails, re-add to delay store so it's retried on next sweep
          metricsCollector.incrementDelayedSweeperErrors();
          logger.error(
            { error, message_id: env.body.message_id, queue: this.config.queue_name },
            'Failed to promote delayed message, re-queueing'
          );
          // Re-add with original delivery time to retry on next sweep
          await this.delayedStore.add(env);
        }
      },
      intervalMs: 1000, // Check every second
      batchSize: 100,
    });

    // Configure schema if provided
    if (config.message_schema && schemaValidator) {
      schemaValidator.setSchema(config.queue_name, config.message_schema);
    }
    // Start the sweeper
    this.delayedSweeper.start();

    // Initialize DLQ if redrive policy configured
    if (config.redrive_policy) {
      this.deadLetterQueue = new InMemoryDeadLetterQueue({
        redriveSink: {
          enqueue: async (env: Envelope<InternalMessage>) => {
            await this.batchedQueue.enqueueBatch([env]);
          },
        },
      });
    }

    // Start FIFO group lock audit if this is a FIFO queue
    if (this.config.fifo_queue) {
      this.fifoGroupLockAuditInterval = setInterval(() => {
        this.auditFifoGroupLocks();
      }, 5000); // Audit every 5 seconds
    }

    // Start background lease expiry sweep
    this.leaseExpirySweepInterval = setInterval(() => {
      this.recoverExpiredLeases().catch(err => {
        logger.error({ err, queue: this.config.queue_name }, 'Error recovering expired leases');
      });
    }, 1000); // Sweep every second

    // Start message retention sweeper
    const retentionSweeperIntervalMs = 60000; // 60 seconds by default
    this.retentionSweeperInterval = setInterval(() => {
      this.sweepExpiredMessages();
    }, retentionSweeperIntervalMs);
  }

  private sweepExpiredMessages(): void {
    const now = Date.now();
    const retentionMs = this.config.message_retention_period_seconds * 1000;
    const expiryThreshold = now - retentionMs;

    const bq = this.batchedQueue as any;
    const pending: Array<Envelope<InternalMessage>> = bq.pending;
    if (!pending || !Array.isArray(pending)) return;

    // Filter out expired messages
    let removedCount = 0;
    for (let i = pending.length - 1; i >= 0; i--) {
      const envelope = pending[i];
      if (envelope.enqueuedAtMs && envelope.enqueuedAtMs < expiryThreshold) {
        pending.splice(i, 1);
        removedCount++;
      }
    }

    if (removedCount > 0) {
      metricsCollector.incrementMessagesExpired(removedCount);
      logger.info(
        { queue: this.config.queue_name, count: removedCount, retention_seconds: this.config.message_retention_period_seconds },
        'Expired messages removed by retention sweeper'
      );
    }
  }

  private auditFifoGroupLocks(): void {
    if (!this.config.fifo_queue) return;

    const bq = this.batchedQueue as any;
    const inflight: Map<string, any> = bq.inflight;
    if (!inflight) return;

    // Build set of group IDs that have in-flight messages
    const activeGroupIds = new Set<string>();
    for (const [_, lease] of inflight) {
      const groupId = lease.envelope.body?.message_group_id;
      if (groupId) {
        activeGroupIds.add(groupId);
      }
    }

    // Clear locks for groups with no in-flight messages
    let clearedCount = 0;
    for (const [groupId, _] of this.fifoGroupLocks) {
      if (!activeGroupIds.has(groupId)) {
        this.fifoGroupLocks.delete(groupId);
        clearedCount++;
        logger.debug(
          { groupId, queue: this.config.queue_name },
          'Orphaned FIFO group lock cleared by audit'
        );
      }
    }

    if (clearedCount > 0) {
      logger.info(
        { queue: this.config.queue_name, clearedCount },
        'FIFO group lock audit cleared orphaned locks'
      );
    }
  }

  async sendMessage(request: SendMessageRequest): Promise<SendMessageResponse> {
    const {
      message_body,
      message_attributes,
      delay_seconds,
      message_group_id,
      message_deduplication_id,
      priority,
    } = request;

    // Validate message size
    if (Buffer.byteLength(message_body, 'utf8') > this.config.max_message_size_bytes) {
      throw new Error('Message body exceeds max size');
    }

    // Validate message schema if configured
    if (this.schemaValidator) {
      const validation = this.schemaValidator.validate(this.config.queue_name, message_body);
      if (!validation.valid) {
        const errorMsg = validation.errors?.join('; ') || 'Schema validation failed';
        throw new Error(`Schema validation failed: ${errorMsg}`);
      }
    }

    // Validate FIFO requirements
    if (this.config.fifo_queue && !message_group_id) {
      throw new Error('message_group_id is required for FIFO queues');
    }

    // Generate message ID
    const message_id = uuidv4();

    // FIFO deduplication
    let dedup_id = message_deduplication_id;
    if (this.config.fifo_queue) {
      if (!dedup_id && this.config.content_based_deduplication) {
        dedup_id = crypto.createHash('md5').update(message_body).digest('hex');
      } else if (!dedup_id) {
        throw new Error('message_deduplication_id is required when content_based_deduplication is false');
      }

      // Check deduplication store (5-minute window)
      const dedupResult = this.dedupStore.putIfAbsent(dedup_id, message_id, 300000);
      if (!dedupResult.reserved) {
        throw new Error('DuplicateMessage');
      }
    }

    const md5_of_body = crypto.createHash('md5').update(message_body).digest('hex');
    const sent_timestamp = new Date().toISOString();

    const internalMessage: InternalMessage = {
      message_id,
      body: message_body,
      attributes: message_attributes
        ? Object.fromEntries(
            Object.entries(message_attributes).map(([k, v]) => [
              k,
              v.string_value ?? v.binary_value?.toString('base64') ?? '',
            ])
          )
        : {},
      system_attributes: {
        SentTimestamp: Date.now().toString(),
        SenderId: 'system',
      },
      md5_of_body,
      sent_timestamp,
      approximate_receive_count: 0,
      message_group_id,
      message_deduplication_id: dedup_id,
      priority,
    };

    if (this.config.fifo_queue) {
      internalMessage.sequence_number = (++this.sequenceCounter).toString();
    }

    // Handle delay
    const effectiveDelay = delay_seconds ?? this.config.delay_seconds;
    const delayUntilMs = effectiveDelay > 0 ? Date.now() + effectiveDelay * 1000 : undefined;

    // Wrap in Envelope using distributed-core wrap() helper
    const envelope: Envelope<InternalMessage> = wrap(internalMessage, {
      id: message_id,
      groupId: message_group_id,
      dedupKey: dedup_id,
      delayUntilMs,
    });

    // Append to replay log for replay capability
    this.replayLog.append(envelope);

    // Route to delayed store or main queue
    if (delayUntilMs && delayUntilMs > Date.now()) {
      this.delayedStore.add(envelope);
    } else {
      const result = await this.batchedQueue.enqueueBatch([envelope]);
      if (result.failed.length > 0) {
        throw new Error(result.failed[0].reason);
      }
      // Notify waiting consumers that a message is available
      this.messageAvailableEmitter.emit('message-available');

      // Check queue depth and trigger webhook
      const bq = this.batchedQueue as any;
      const queueDepth = bq.pendingCount?.() ?? 0;
      if (queueDepth > 0) {
        await webhookManager.triggerEvent(this.config.queue_name, 'queue_depth_exceeded', {
          queue_depth: queueDepth,
        });
      }
    }

    logger.debug({ message_id, queue: this.config.queue_name }, 'Message sent');

    return {
      message_id,
      md5_of_message_body: md5_of_body,
      sequence_number: internalMessage.sequence_number,
    };
  }

  async sendMessageBatch(request: SendMessageBatchRequest): Promise<SendMessageBatchResponse> {
    const successful: SendMessageBatchResultEntry[] = [];
    const failed: BatchResultErrorEntry[] = [];

    for (const entry of request.entries) {
      try {
        const response = await this.sendMessage({
          queue_name: request.queue_name,
          message_body: entry.message_body,
          message_attributes: entry.message_attributes,
          delay_seconds: entry.delay_seconds,
          message_group_id: entry.message_group_id,
          message_deduplication_id: entry.message_deduplication_id,
        });

        successful.push({
          id: entry.id,
          message_id: response.message_id,
          md5_of_message_body: response.md5_of_message_body,
          md5_of_message_attributes: response.md5_of_message_attributes,
          sequence_number: response.sequence_number,
        });
      } catch (err) {
        failed.push({
          id: entry.id,
          sender_fault: true,
          code: 'SendMessageFailed',
          message: err instanceof Error ? err.message : 'Unknown error',
        });
      }
    }

    logger.debug(
      { queue: this.config.queue_name, successful: successful.length, failed: failed.length },
      'Batch send completed'
    );

    return { successful, failed };
  }

  private async recoverExpiredLeases(): Promise<void> {
    const now = Date.now();
    const bq = this.batchedQueue as any;
    const inflight: Map<string, any> = bq.inflight;
    if (!inflight) return;

    const expiredLeases: any[] = [];
    for (const [_id, lease] of inflight) {
      if (lease.leaseExpiresAtMs <= now) {
        expiredLeases.push(lease);
      }
    }

    // Use nackBatch to properly increment attemptCount
    if (expiredLeases.length > 0) {
      logger.debug(
        { queue: this.config.queue_name, count: expiredLeases.length },
        'Recovering expired leases via nackBatch'
      );
      await this.batchedQueue.nackBatch(expiredLeases, { retry: true });

      // Clear FIFO group locks for expired messages
      if (this.config.fifo_queue) {
        for (const lease of expiredLeases) {
          if (lease.envelope.body?.message_group_id) {
            const groupId = lease.envelope.body.message_group_id;
            this.fifoGroupLocks.delete(groupId);
            logger.debug(
              { groupId, messageId: lease.envelope.body.message_id, queue: this.config.queue_name },
              'FIFO group lock cleared on lease expiry'
            );
          }
        }
      }
    }

    // Don't delete receipt handles here - let them be cleaned up on access
    // This allows us to distinguish "expired" from "unknown" handles
  }

  async receiveMessage(request: ReceiveMessageRequest): Promise<ReceiveMessageResponse> {
    const maxMessages = request.max_number_of_messages ?? 1;
    const visibilityTimeout =
      request.visibility_timeout ?? this.config.visibility_timeout_seconds;
    const waitTimeSeconds = Math.min(request.wait_time_seconds ?? 0, 20); // SQS max is 20s

    const messages: Message[] = [];

    // Recover expired leases (visibility timeout expiry)
    await this.recoverExpiredLeases();

    // Helper function to attempt receiving messages
    const attemptReceive = async (): Promise<Message[]> => {
      const receivedMessages: Message[] = [];

      // Check in-flight limit
      const bq = this.batchedQueue as any;
      const currentInflight = bq.inflightCount?.() ?? 0;
      const maxInflight = this.config.max_inflight_messages ?? 120000; // SQS default

      // Calculate how many messages we can lease without exceeding the limit
      const availableSlots = Math.max(0, maxInflight - currentInflight);
      const effectiveMaxMessages = Math.min(maxMessages, availableSlots);

      // If no slots available, return empty immediately
      if (effectiveMaxMessages === 0) {
        logger.debug(
          { queue: this.config.queue_name, currentInflight, maxInflight },
          'In-flight limit reached, returning empty'
        );
        return receivedMessages;
      }

      // FIFO queues: only one message per group at a time
      const processedGroups = new Set<string>();

      // For FIFO queues, scan one at a time to find messages from different groups
      // while preserving queue order. For standard queues, lease the batch at once.
      let leases: Array<BatchLease<InternalMessage>>;
      if (this.config.fifo_queue) {
      leases = [];
      const pendingCount = bq.pendingCount?.() ?? bq.pending?.length ?? 0;
      const skipped: Array<BatchLease<InternalMessage>> = [];

      for (let i = 0; i < pendingCount && leases.length < effectiveMaxMessages; i++) {
        const batch = await this.batchedQueue.leaseBatch('worker', {
          maxMessages: 1,
          durationMs: visibilityTimeout * 1000,
          nowMs: Date.now(),
        });
        if (batch.length === 0) break;
        const lease = batch[0];
        const msg = lease.envelope.body;
        const gid = msg.message_group_id;

        if (gid && (this.fifoGroupLocks.get(gid) || processedGroups.has(gid))) {
          skipped.push(lease);
          continue;
        }

        if (gid) {
          this.fifoGroupLocks.set(gid, true);
          processedGroups.add(gid);
        }
        leases.push(lease);
      }

      // Return skipped messages to the queue in reverse order to preserve ordering
      for (let i = skipped.length - 1; i >= 0; i--) {
        await this.batchedQueue.nackBatch([skipped[i]], { retry: true });
      }
    } else {
      const leasedBatch = await this.batchedQueue.leaseBatch('worker', {
        maxMessages: effectiveMaxMessages,
        durationMs: visibilityTimeout * 1000,
        nowMs: Date.now(),
      });
      leases = Array.from(leasedBatch); // Convert readonly array to mutable
    }

    for (const lease of leases) {
      const internalMessage = lease.envelope.body;
      const attemptCount = lease.attemptCount;

      // Update receive count and timestamp
      const approximate_receive_count = attemptCount + 1;
      if (!internalMessage.first_receive_timestamp) {
        internalMessage.first_receive_timestamp = new Date().toISOString();
        internalMessage.system_attributes.ApproximateFirstReceiveTimestamp =
          Date.now().toString();
      }
      internalMessage.system_attributes.ApproximateReceiveCount =
        approximate_receive_count.toString();

      // Check DLQ routing
      logger.debug(
        {
          message_id: internalMessage.message_id,
          queue: this.config.queue_name,
          approximate_receive_count,
          max_receive_count: this.config.redrive_policy?.max_receive_count,
          has_redrive_policy: !!this.config.redrive_policy,
          attemptCount: attemptCount
        },
        'Checking DLQ routing'
      );
      if (
        this.config.redrive_policy &&
        approximate_receive_count > this.config.redrive_policy.max_receive_count
      ) {
        logger.info(
          { message_id: internalMessage.message_id, queue: this.config.queue_name },
          'Message moved to DLQ (max receive count exceeded)'
        );

        // Move to DLQ
        if (this.dlqCallback) {
          await this.dlqCallback(lease.envelope);
        }
        if (this.deadLetterQueue) {
          await this.deadLetterQueue.put(lease.envelope, {
            lastError: 'Max receive count exceeded',
            failedAtMs: Date.now(),
            totalAttempts: approximate_receive_count,
          });

          const dlqDepth = await this.getDLQDepth();
          logger.debug(
            { message_id: internalMessage.message_id, dlqDepth },
            'After DLQ put'
          );

          // Update DLQ depth metric
          metricsCollector.setDlqDepth(this.config.queue_name, dlqDepth);

          // Trigger webhook for DLQ threshold
          await webhookManager.triggerEvent(this.config.queue_name, 'dlq_threshold_exceeded', {
            dlq_depth: dlqDepth,
            message_id: internalMessage.message_id,
          });
        }
        metricsCollector.incrementMessagesSentToDlq();
        metricsCollector.incrementMessagesSentToDlqByQueue(
          this.config.queue_name,
          'max_receive_count_exceeded'
        );

        // Complete (remove from main queue)
        await this.batchedQueue.completeBatch([lease]);
        continue;
      }

      // Generate receipt handle
      const receipt_handle = uuidv4();
      this.receiptHandles.set(receipt_handle, {
        lease,
        expiresAtMs: lease.leaseExpiresAtMs,
      });

      receivedMessages.push({
        ...internalMessage,
        approximate_receive_count,
        receipt_handle,
      });

      logger.debug(
        { message_id: internalMessage.message_id, queue: this.config.queue_name },
        'Message received'
      );
    }

      return receivedMessages;
    };

    // Attempt immediate receive
    messages.push(...(await attemptReceive()));

    // If no messages and wait_time_seconds > 0, implement long polling
    if (messages.length === 0 && waitTimeSeconds > 0) {
      const waitUntil = Date.now() + waitTimeSeconds * 1000;

      await new Promise<void>((resolve) => {
        const onMessage = () => {
          this.messageAvailableEmitter.removeListener('message-available', onMessage);
          clearTimeout(timeout);
          resolve();
        };

        const timeout = setTimeout(() => {
          this.messageAvailableEmitter.removeListener('message-available', onMessage);
          resolve();
        }, Math.max(0, waitUntil - Date.now()));

        this.messageAvailableEmitter.once('message-available', onMessage);
      });

      // Retry receive after wait
      if (Date.now() < waitUntil) {
        messages.push(...(await attemptReceive()));
      }
    }

    return { messages };
  }

  async deleteMessage(request: DeleteMessageRequest): Promise<DeleteMessageResponse> {
    const { receipt_handle } = request;

    const entry = this.receiptHandles.get(receipt_handle);
    if (!entry) {
      throw new Error('Invalid receipt handle: handle does not exist or has expired');
    }

    // Check if receipt handle has expired
    if (entry.expiresAtMs <= Date.now()) {
      this.receiptHandles.delete(receipt_handle);
      throw new Error('Receipt handle expired: visibility timeout has passed');
    }

    const internalMessage = entry.lease.envelope.body;

    // Release FIFO group lock
    if (this.config.fifo_queue && internalMessage.message_group_id) {
      this.fifoGroupLocks.delete(internalMessage.message_group_id);
    }

    // Complete the lease (removes from queue)
    await this.batchedQueue.completeBatch([entry.lease]);
    this.receiptHandles.delete(receipt_handle);

    logger.debug(
      { message_id: internalMessage.message_id, queue: this.config.queue_name },
      'Message deleted'
    );

    return { success: true };
  }

  async changeMessageVisibility(
    request: ChangeMessageVisibilityRequest
  ): Promise<ChangeMessageVisibilityResponse> {
    const { receipt_handle, visibility_timeout } = request;

    const entry = this.receiptHandles.get(receipt_handle);
    if (!entry) {
      throw new Error('Invalid receipt handle: handle does not exist or has expired');
    }

    // Check if expired
    if (entry.expiresAtMs <= Date.now()) {
      this.receiptHandles.delete(receipt_handle);
      throw new Error('Receipt handle expired: visibility timeout has passed');
    }

    // BatchedQueue doesn't support changing visibility directly
    // We nack the message and re-lease it with new timeout
    await this.batchedQueue.nackBatch([entry.lease], { retry: true });
    this.receiptHandles.delete(receipt_handle);

    // Re-lease with new visibility timeout
    const newLeases = await this.batchedQueue.leaseBatch('worker', {
      maxMessages: 1,
      durationMs: visibility_timeout * 1000,
      nowMs: Date.now(),
    });

    let newReceiptHandle: string | undefined;
    if (newLeases.length > 0) {
      newReceiptHandle = uuidv4();
      this.receiptHandles.set(newReceiptHandle, {
        lease: newLeases[0],
        expiresAtMs: newLeases[0].leaseExpiresAtMs,
      });

      logger.debug(
        {
          message_id: entry.lease.envelope.body.message_id,
          queue: this.config.queue_name,
          new_receipt_handle: newReceiptHandle,
        },
        'Visibility timeout changed'
      );
    } else {
      logger.warn(
        { message_id: entry.lease.envelope.body.message_id, queue: this.config.queue_name },
        'Failed to re-lease message after visibility change'
      );
    }

    return { success: true, new_receipt_handle: newReceiptHandle };
  }

  async getQueueAttributes(
    _request: GetQueueAttributesRequest
  ): Promise<GetQueueAttributesResponse> {
    // InMemoryBatchedQueue exposes pendingCount() and inflightCount()
    const batchedQueue = this.batchedQueue as any;
    const pendingCount = batchedQueue.pendingCount?.() ?? 0;
    const inflightCount = batchedQueue.inflightCount?.() ?? 0;
    const delayedCount = this.getDelayedQueueDepth();
    const dlqDepth = await this.getDLQDepth();
    const maxInflight = this.config.max_inflight_messages ?? 0;
    const inflightSaturation =
      maxInflight > 0 ? ((inflightCount / maxInflight) * 100).toFixed(2) : '0';

    // Calculate age of oldest message
    let oldestMessageAgeSeconds = 0;
    if (batchedQueue.pending && batchedQueue.pending.length > 0) {
      const oldestEnvelope = batchedQueue.pending[0];
      if (oldestEnvelope?.enqueuedAtMs) {
        oldestMessageAgeSeconds = Math.floor((Date.now() - oldestEnvelope.enqueuedAtMs) / 1000);
      }
    }

    return {
      attributes: {
        QueueArn: `arn:message-queue:queue:${this.config.queue_name}`,
        ApproximateNumberOfMessages: pendingCount.toString(),
        ApproximateNumberOfMessagesNotVisible: inflightCount.toString(),
        ApproximateNumberOfMessagesDelayed: delayedCount.toString(),
        ApproximateNumberOfMessagesInDLQ: dlqDepth.toString(),
        ApproximateAgeOfOldestMessage: oldestMessageAgeSeconds.toString(),
        MaxInflightMessages: maxInflight.toString(),
        InflightSaturationPercent: inflightSaturation,
        VisibilityTimeout: this.config.visibility_timeout_seconds.toString(),
        MessageRetentionPeriod: this.config.message_retention_period_seconds.toString(),
        MaximumMessageSize: this.config.max_message_size_bytes.toString(),
      },
    };
  }

  async purgeQueue(_request: PurgeQueueRequest): Promise<PurgeQueueResponse> {
    const now = Date.now();
    if (now - this.lastPurgeTimestamp < 60000) {
      throw new Error('Purge in progress');
    }

    // InMemoryBatchedQueue doesn't expose a purge method
    // We need to drain all messages by leasing and completing them
    const batchedQueue = this.batchedQueue as any;
    const pendingCount = batchedQueue.pendingCount?.() ?? 0;

    for (let i = 0; i < pendingCount; i += 100) {
      const leases = await this.batchedQueue.leaseBatch('purge', {
        maxMessages: 100,
        durationMs: 1000,
        nowMs: Date.now(),
      });
      if (leases.length > 0) {
        await this.batchedQueue.completeBatch(leases);
      }
      if (leases.length < 100) break;
    }

    this.receiptHandles.clear();
    this.lastPurgeTimestamp = now;

    logger.info({ queue: this.config.queue_name }, 'Queue purged');

    return { success: true };
  }

  getConfig(): QueueConfiguration {
    return this.config;
  }

  getDelayedQueueDepth(): number {
    const delayedStore = this.delayedStore as any;
    return delayedStore.size?.() ?? 0;
  }

  deleteExpiredMessages(retentionMs: number): number {
    const now = Date.now();
    const expiryThreshold = now - retentionMs;

    const bq = this.batchedQueue as any;
    const pending: Array<Envelope<InternalMessage>> = bq.pending;
    if (!pending || !Array.isArray(pending)) return 0;

    // Filter out expired messages
    let removedCount = 0;
    for (let i = pending.length - 1; i >= 0; i--) {
      const envelope = pending[i];
      if (envelope.enqueuedAtMs && envelope.enqueuedAtMs < expiryThreshold) {
        pending.splice(i, 1);
        removedCount++;
      }
    }

    if (removedCount > 0) {
      logger.debug(
        { queue: this.config.queue_name, count: removedCount },
        'Expired messages deleted manually'
      );
    }

    return removedCount;
  }

  async shutdown(): Promise<void> {
    // Stop the delayed sweeper
    await this.delayedSweeper.stop();

    // Stop FIFO group lock audit
    if (this.fifoGroupLockAuditInterval) {
      clearInterval(this.fifoGroupLockAuditInterval);
      this.fifoGroupLockAuditInterval = undefined;
    }

    // Stop lease expiry sweep
    if (this.leaseExpirySweepInterval) {
      clearInterval(this.leaseExpirySweepInterval);
      this.leaseExpirySweepInterval = undefined;
    }

    // Stop retention sweeper
    if (this.retentionSweeperInterval) {
      clearInterval(this.retentionSweeperInterval);
      this.retentionSweeperInterval = undefined;
    }
  }

  getDLQ(): DeadLetterQueue<InternalMessage> | undefined {
    return this.deadLetterQueue;
  }

  setDlqCallback(cb: (envelope: Envelope<InternalMessage>) => Promise<void>): void {
    this.dlqCallback = cb;
  }

  async inspectDLQ(maxMessages: number = 10): Promise<InternalMessage[]> {
    if (!this.deadLetterQueue) {
      return [];
    }
    const page = await this.deadLetterQueue.list({ limit: maxMessages });
    return page.items.map((entry) => entry.envelope.body);
  }

  async purgeDLQ(): Promise<number> {
    if (!this.deadLetterQueue) {
      return 0;
    }
    const count = await this.deadLetterQueue.purgeAll();
    logger.info({ queue: this.config.queue_name, count }, 'DLQ purged');
    return count;
  }

  async redriveMessage(messageId: string): Promise<boolean> {
    if (!this.deadLetterQueue) {
      return false;
    }

    const page = await this.deadLetterQueue.list({ limit: 1000 });
    const entry = page.items.find((e) => e.envelope.body.message_id === messageId);

    if (!entry) {
      logger.warn({ messageId, queue: this.config.queue_name }, 'Message not found in DLQ');
      return false;
    }

    // Redrive single message
    await this.deadLetterQueue.redrive([entry.envelope]);

    metricsCollector.incrementDlqRedrive(this.config.queue_name);
    logger.info({ messageId, queue: this.config.queue_name }, 'Message redriven from DLQ');
    return true;
  }

  async getDLQDepth(): Promise<number> {
    if (!this.deadLetterQueue) {
      return 0;
    }
    return await this.deadLetterQueue.size();
  }

  async enqueueRaw(envelope: Envelope<InternalMessage>): Promise<void> {
    const copy = { ...envelope, attemptCount: 0 };
    await this.batchedQueue.enqueueBatch([copy]);
  }

  /**
   * Replay messages from a specific offset or timestamp.
   * @param fromOffset - Offset to start replay from (0-indexed)
   * @param fromTimestamp - ISO timestamp to start replay from
   * @param targetQueue - Optional target queue to re-deliver to (defaults to this queue)
   * @returns Number of messages replayed
   */
  async replayMessages(options: {
    fromOffset?: number;
    fromTimestamp?: string;
    targetQueue?: QueueInstance;
  }): Promise<number> {
    const { fromOffset, fromTimestamp, targetQueue } = options;

    // Determine replay start point
    let from: number | { atMs: number };
    if (fromOffset !== undefined) {
      from = fromOffset;
    } else if (fromTimestamp) {
      from = { atMs: new Date(fromTimestamp).getTime() };
    } else {
      throw new Error('Either fromOffset or fromTimestamp must be specified');
    }

    let replayedCount = 0;
    const target = targetQueue ?? this;

    // Use ReplayLog to iterate from the specified point
    const result = await this.replayLog.replay({
      from,
      to: 'latest',
      handler: async (env: Envelope<InternalMessage>) => {
        // Re-enqueue to target queue
        await target.enqueueRaw(env);
        replayedCount++;
      },
      concurrency: 1, // Maintain order
    });

    logger.info(
      {
        queue: this.config.queue_name,
        fromOffset,
        fromTimestamp,
        replayed: result.replayed,
        lastOffset: result.lastOffset,
      },
      'Message replay completed'
    );

    return replayedCount;
  }

  getReplayLogSize(): number {
    return this.replayLog.size();
  }
}

// QueueService — core orchestrator wrapping distributed-core primitives

import type { Cluster } from 'distributed-core';
import { withTimeout, OperationTimeoutError } from 'distributed-core';
import { InMemoryBatchedQueue, type BatchedQueue } from 'distributed-core/messaging-queue';
import logger from '../logger.js';
import type {
  QueueConfiguration,
  CreateQueueRequest,
  CreateQueueResponse,
  EnsureQueueResponse,
  DeleteQueueRequest,
  DeleteQueueResponse,
  SendMessageRequest,
  SendMessageResponse,
  SendMessageBatchRequest,
  SendMessageBatchResponse,
  ReceiveMessageRequest,
  ReceiveMessageResponse,
  DeleteMessageRequest,
  DeleteMessageResponse,
  GetQueueAttributesRequest,
  GetQueueAttributesResponse,
  PurgeQueueRequest,
  PurgeQueueResponse,
  ChangeMessageVisibilityRequest,
  ChangeMessageVisibilityResponse,
  RedriveMessageRequest,
  RedriveMessageResponse,
  MessageAttributeValue,
} from '../types/index.js';
import { QueueInstance, type InternalMessage } from './QueueInstance.js';
import { SchemaValidator } from './SchemaValidator.js';
import {
  consumerGroupManager,
  type AssignmentStrategy,
  type PartitionAssignment,
} from './ConsumerGroupManager.js';
import type { MessageStore } from '../storage/MessageStore.js';
import { InMemoryMessageStore } from '../storage/InMemoryMessageStore.js';
import { DurableBackedBatchedQueue } from '../storage/DurableBackedBatchedQueue.js';
import type { LeaseStore } from '../storage/LeaseStore.js';
import { InMemoryLeaseStore } from '../storage/InMemoryLeaseStore.js';
import type { DlqRecord, DlqStore, RedriveAuditRecord } from '../storage/DlqStore.js';
import { InMemoryDlqStore } from '../storage/InMemoryDlqStore.js';
import type { QueueMetadataStore } from '../storage/QueueMetadataStore.js';
import { InMemoryQueueMetadataStore } from '../storage/InMemoryQueueMetadataStore.js';
import { webhookManager } from './WebhookManager.js';
import type { WebhookEventType, WebhookSubscription } from '../types/index.js';
import { BackpressureError } from './BackpressureError.js';
import { QueueDepthExceededError, computeRetryAfter } from './QueueDepthExceededError.js';
import { type MetricsPort, getDefaultMetricsPort } from './MetricsPort.js';
import { queueAuditLog } from './QueueAuditLog.js';
import { DeliveryQueueOperations } from './DeliveryQueueOperations.js';
import { DeliveryStoreError, type DeliveryStore } from '../storage/delivery/DeliveryStore.js';

/**
 * Phase 4.4: replay-window for redrive idempotency keys, in seconds.
 * Default 24h. Operators set REDRIVE_IDEMPOTENCY_TTL_SECONDS to widen
 * or narrow the window. Read per-call so tests can override at
 * runtime; a non-integer or non-positive override falls back to the
 * default rather than disabling the feature silently.
 */
function parseRedriveIdempotencyTtlSeconds(): number {
  const raw = process.env.REDRIVE_IDEMPOTENCY_TTL_SECONDS;
  if (!raw) return 86400;
  const n = Number.parseInt(raw, 10);
  return Number.isFinite(n) && n > 0 ? n : 86400;
}

/** Best-effort JSON stringify with circular-reference fallback. */
function safeStringify(value: unknown): string {
  try {
    return JSON.stringify(value);
  } catch {
    try {
      return JSON.stringify(value, (_k, v) =>
        typeof v === 'bigint' ? v.toString() : v,
      );
    } catch {
      return String(value);
    }
  }
}

export interface QueueServiceOptions {
  /** Transactional delivery authority. Mutually exclusive with legacy stores. */
  deliveryStore?: DeliveryStore;
  /**
   * Pluggable durable persistence floor (MQ-Phase 1). Defaults to a
   * no-op InMemoryMessageStore so existing tests + single-node dev
   * behavior remain byte-identical.
   */
  messageStore?: MessageStore;
  /**
   * Pluggable durable lease store (MQ-Phase 2). Defaults to
   * InMemoryLeaseStore (process-local; semantics identical to
   * pre-Phase-2 behavior).
   */
  leaseStore?: LeaseStore;
  /**
   * Pluggable durable DLQ store (MQ-Phase 3). Defaults to
   * InMemoryDlqStore. Persists DLQ records + redrive audit log for
   * operator visibility + min-age-filtered redrive.
   */
  dlqStore?: DlqStore;
  /**
   * Pluggable durable queue-metadata store (MQ-Phase 6). Defaults to
   * InMemoryQueueMetadataStore. Mirrors createQueue / deleteQueue
   * writes into the durable backbone so a restarted MQ replica can
   * rehydrate without depending on the MessageStore's embedded config
   * row (the two stores share the same DDB partition; either path
   * works).
   */
  queueMetadataStore?: QueueMetadataStore;
  /**
   * Metrics port for backpressure / redrive counter bumps. Defaults to
   * whatever `setDefaultMetricsPort` has been wired with at the
   * application boundary (see `src/services/MetricsPort.ts`). Tests can
   * pass a fake to assert on the bump.
   */
  metrics?: MetricsPort;
}

export class QueueService {
  private readonly delivery?: DeliveryQueueOperations;
  private queues: Map<string, QueueInstance> = new Map();
  private cluster: Cluster | null = null;
  private readonly messageStore: MessageStore;
  private readonly leaseStore: LeaseStore;
  private readonly dlqStore: DlqStore;
  private readonly queueMetadataStore: QueueMetadataStore;
  private readonly useDurableStore: boolean;
  private readonly useDurableMetadata: boolean;
  /** Shared schema registry: one instance shared across all QueueInstances. */
  private readonly schemaValidator: SchemaValidator;
  private readonly explicitMetrics?: MetricsPort;

  // Lazy resolution mirrors QueueAuditLog — see comment there. Lets the
  // server/index.ts boot path wire `setDefaultMetricsPort` after this
  // module is imported, without forcing every construction site to
  // pass a port explicitly.
  private get metrics(): MetricsPort {
    return this.explicitMetrics ?? getDefaultMetricsPort();
  }

  constructor(opts: QueueServiceOptions = {}) {
    if (opts.deliveryStore && (opts.messageStore || opts.leaseStore || opts.dlqStore || opts.queueMetadataStore)) {
      throw new Error('Transactional delivery cannot be mixed with legacy stores');
    }
    this.delivery = opts.deliveryStore ? new DeliveryQueueOperations(opts.deliveryStore) : undefined;
    this.messageStore = opts.messageStore ?? new InMemoryMessageStore();
    this.leaseStore = opts.leaseStore ?? new InMemoryLeaseStore();
    this.dlqStore = opts.dlqStore ?? new InMemoryDlqStore();
    this.queueMetadataStore =
      opts.queueMetadataStore ?? new InMemoryQueueMetadataStore();
    this.explicitMetrics = opts.metrics;
    // The InMemoryMessageStore is a no-op so we can skip the durable
    // wrapper entirely when it's selected — keeps the hot path
    // byte-identical for backwards-compat.
    this.useDurableStore = !(this.messageStore instanceof InMemoryMessageStore);
    // The InMemoryQueueMetadataStore is also a no-op so skip the dual
    // write when it's wired (it would just shadow the existing
    // messageStore.putQueueConfig path).
    this.useDurableMetadata = !(
      this.queueMetadataStore instanceof InMemoryQueueMetadataStore
    );
    // Shared schema registry: one DC-backed SchemaValidator instance shared
    // across all QueueInstances so queue-level schemas accumulate here.
    this.schemaValidator = new SchemaValidator();
  }

  private requireLegacyOperation(operation: string): void {
    if (this.delivery) throw new DeliveryStoreError('UnsupportedOperation', `${operation} is not yet available for transactional delivery`);
  }

  subscriptionOperations(): DeliveryQueueOperations {
    if (!this.delivery) throw new DeliveryStoreError('UnsupportedOperation', 'Durable subscriptions require transactional delivery storage');
    return this.delivery;
  }

  /** Storage-backed listing for transports; the synchronous legacy API is retained. */
  async listQueuesAsync(prefix?: string): Promise<string[]> {
    return this.delivery ? this.delivery.listQueues(prefix) : this.listQueues(prefix);
  }

  /** Phase 3: expose the DLQ store for direct list/admin endpoints. */
  getDlqStore(): DlqStore {
    this.requireLegacyOperation('getDlqStore');
    return this.dlqStore;
  }

  setCluster(cluster: Cluster) {
    this.requireLegacyOperation('setCluster');
    this.cluster = cluster;
    this.registerPeerHandlers();
    logger.info('QueueService cluster integration enabled');
  }

  private registerPeerHandlers() {
    if (!this.cluster) {
      return;
    }
    // v0.20.0 surface: cluster.peer is PeerMessaging | null. Capture both
    // into locals so TS narrows across the closures and so we no-op if
    // the peer plane isn't available on this cluster instance.
    const peer = this.cluster.peer;
    if (!peer) {
      logger.warn('cluster.peer is null; skipping peer handler registration');
      return;
    }

    // v0.20.0 changed PeerRequestHandler to receive PeerMessageContext,
    // so payload comes off ctx; type params on onPeerRequest pin the
    // request/response shapes.
    peer.onPeerRequest<SendMessageRequest, SendMessageResponse>(
      'queue:sendMessage',
      async ({ payload }) => {
        const queueInstance = this.queues.get(payload.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${payload.queue_name} does not exist`);
        }
        return queueInstance.sendMessage(payload);
      }
    );

    peer.onPeerRequest<SendMessageBatchRequest, SendMessageBatchResponse>(
      'queue:sendMessageBatch',
      async ({ payload }) => {
        const queueInstance = this.queues.get(payload.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${payload.queue_name} does not exist`);
        }
        return queueInstance.sendMessageBatch(payload);
      }
    );

    peer.onPeerRequest<ReceiveMessageRequest, ReceiveMessageResponse>(
      'queue:receiveMessage',
      async ({ payload }) => {
        const queueInstance = this.queues.get(payload.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${payload.queue_name} does not exist`);
        }
        return queueInstance.receiveMessage(payload);
      }
    );

    peer.onPeerRequest<DeleteMessageRequest, DeleteMessageResponse>(
      'queue:deleteMessage',
      async ({ payload }) => {
        const queueInstance = this.queues.get(payload.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${payload.queue_name} does not exist`);
        }
        return queueInstance.deleteMessage(payload);
      }
    );

    peer.onPeerRequest<ChangeMessageVisibilityRequest, ChangeMessageVisibilityResponse>(
      'queue:changeMessageVisibility',
      async ({ payload }) => {
        const queueInstance = this.queues.get(payload.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${payload.queue_name} does not exist`);
        }
        return queueInstance.changeMessageVisibility(payload);
      }
    );

    peer.onPeerRequest<GetQueueAttributesRequest, GetQueueAttributesResponse>(
      'queue:getQueueAttributes',
      async ({ payload }) => {
        const queueInstance = this.queues.get(payload.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${payload.queue_name} does not exist`);
        }
        return queueInstance.getQueueAttributes(payload);
      }
    );

    peer.onPeerRequest<PurgeQueueRequest, PurgeQueueResponse>(
      'queue:purgeQueue',
      async ({ payload }) => {
        const queueInstance = this.queues.get(payload.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${payload.queue_name} does not exist`);
        }
        return queueInstance.purgeQueue(payload);
      }
    );

    peer.onPeerRequest<DeleteQueueRequest, { success: boolean }>(
      'queue:deleteQueue',
      async ({ payload }) => {
        const { queue_name } = payload;
        const queueInstance = this.queues.get(queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${queue_name} does not exist`);
        }
        this.queues.delete(queue_name);
        await queueInstance.shutdown();
        if (this.useDurableStore) {
          try {
            await this.messageStore.deleteQueue(queue_name);
          } catch (err) {
            logger.warn({ queue_name, err }, 'Durable deleteQueue failed (peer path); TTL will reap');
          }
        }
        // Phase 2: also clear durable leases.
        try {
          await this.leaseStore.clearQueue(queue_name);
        } catch (err) {
          logger.warn({ queue_name, err }, 'Durable lease clearQueue failed (peer path); TTL will reap');
        }
        // Phase 3: clear durable DLQ rows for the deleted queue.
        try {
          await this.dlqStore.clearDlqRecords(queue_name);
        } catch (err) {
          logger.warn({ queue_name, err }, 'Durable DLQ clearDlqRecords failed (peer path); TTL will reap');
        }
        // Phase 6: clear durable metadata row.
        if (this.useDurableMetadata) {
          try {
            await this.queueMetadataStore.delete(queue_name);
          } catch (err) {
            logger.warn({ queue_name, err }, 'QueueMetadataStore delete failed (peer path; non-fatal)');
          }
        }
        logger.info({ queue_name }, 'Queue deleted');
        return { success: true };
      }
    );

    logger.info('Registered peer request handlers for queue operations');
  }

  private async claimQueue(queueName: string): Promise<void> {
    if (!this.cluster) {
      return;
    }
    try {
      await this.cluster.router.claim(queueName);
      logger.debug({ queueName }, 'Claimed queue ownership');
    } catch (error) {
      logger.warn({ queueName, error }, 'Failed to claim queue ownership');
    }
  }

  private async forwardOrHandle<TReq, TRes>(
    queueName: string,
    topic: string,
    request: TReq,
    localHandler: () => Promise<TRes>
  ): Promise<TRes> {
    if (!this.cluster) {
      // Single-node mode: handle locally
      return localHandler();
    }

    // Multi-node mode: forward to owner if not local.
    // handleOrForward returns `undefined` after a successful forward (the
    // request was dispatched one-way to the owner). Our callers expect a
    // synchronous response, so surface a clear error rather than silently
    // returning undefined — the proper request/response path lives on the
    // peer-handler side of the forward.
    const result = await this.cluster.router.handleOrForward<TRes>(
      queueName,
      topic,
      request,
      localHandler,
      { timeoutMs: 5000 }
    );
    if (result === undefined) {
      throw new Error(
        `forwardOrHandle: request for queue "${queueName}" (topic "${topic}") was forwarded to remote owner but no synchronous response is available`
      );
    }
    return result;
  }

  async createQueue(request: CreateQueueRequest): Promise<CreateQueueResponse> {
    if (this.delivery) return this.delivery.createQueue(request);
    const { queue_name, configuration } = request;

    if (this.queues.has(queue_name)) {
      throw new Error(`Queue ${queue_name} already exists`);
    }

    const config: QueueConfiguration = {
      queue_name,
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      fifo_queue: false,
      content_based_deduplication: false,
      ...configuration,
    };

    // P4.2: register message_schema with the shared schema registry.
    // The enforce flag is config-driven; advisory is the default.
    if (config.message_schema) {
      this.schemaValidator.setSchema(queue_name, config.message_schema, {
        enforce: config.message_schema_enforce === true,
      });
    }

    const batchedQueue: BatchedQueue<InternalMessage> = this.useDurableStore
      ? new DurableBackedBatchedQueue<InternalMessage>({
          store: this.messageStore,
          queueName: queue_name,
        })
      : new InMemoryBatchedQueue<InternalMessage>();
    const queueInstance = new QueueInstance(config, batchedQueue, this.schemaValidator, this.leaseStore);

    if (config.redrive_policy) {
      const dlqArn = config.redrive_policy.dead_letter_target_arn;
      const dlqQueueName = dlqArn.split(':').pop()!;
      queueInstance.setDlqCallback(async (envelope) => {
        const dlqQueue = this.queues.get(dlqQueueName);
        if (dlqQueue) {
          await dlqQueue.enqueueRaw(envelope);
        }
        // Phase 3: also record a structured DLQ row (durable when
        // ddbStore is on; in-memory observability otherwise).
        await this.recordDlqEntry(queue_name, dlqQueueName, envelope);
      });
    }

    this.queues.set(queue_name, queueInstance);

    // Persist queue config to durable store (no-op for memory mode).
    if (this.useDurableStore) {
      await this.messageStore.putQueueConfig(config);
    }
    // Phase 6: also write through the dedicated metadata store. The
    // schema is identical (PK = queue#<name>, SK = config) so both
    // writers land on the same row; the metadata store additionally
    // tracks created_at / updated_at + denormalized scalars.
    if (this.useDurableMetadata) {
      try {
        await this.queueMetadataStore.put(config);
      } catch (err) {
        logger.warn(
          { queue_name, err },
          'QueueMetadataStore put failed (non-fatal)',
        );
      }
    }

    // Claim queue ownership in cluster
    await this.claimQueue(queue_name);

    logger.info({ queue_name }, 'Queue created');

    return {
      queue_url: `/queues/${queue_name}`,
      queue_arn: `arn:message-queue:queue:${queue_name}`,
    };
  }

  /**
   * Re-hydrate queues from the durable MessageStore. Called once at boot
   * after the QueueService is constructed. Safe to call multiple times
   * (idempotent — already-loaded queues are skipped). No-op when the
   * store is InMemoryMessageStore.
   */
  async hydrateFromStore(): Promise<{ queues: number; messages: number }> {
    if (this.delivery) return { queues: 0, messages: 0 };
    if (!this.useDurableStore) return { queues: 0, messages: 0 };
    const names = await this.messageStore.listQueueNames();
    let messageTotal = 0;
    for (const queue_name of names) {
      if (this.queues.has(queue_name)) continue;
      const config = await this.messageStore.getQueueConfig(queue_name);
      if (!config) continue;
      const batchedQueue = new DurableBackedBatchedQueue<InternalMessage>({
        store: this.messageStore,
        queueName: queue_name,
      });
      if (config.message_schema) {
        this.schemaValidator.setSchema(queue_name, config.message_schema, {
          enforce: config.message_schema_enforce === true,
        });
      }
      const queueInstance = new QueueInstance(config, batchedQueue, this.schemaValidator, this.leaseStore);
      if (config.redrive_policy) {
        const dlqArn = config.redrive_policy.dead_letter_target_arn;
        const dlqQueueName = dlqArn.split(':').pop()!;
        queueInstance.setDlqCallback(async (envelope) => {
          const dlqQueue = this.queues.get(dlqQueueName);
          if (dlqQueue) {
            await dlqQueue.enqueueRaw(envelope);
          }
          await this.recordDlqEntry(queue_name, dlqQueueName, envelope);
        });
      }
      this.queues.set(queue_name, queueInstance);
      const count = await batchedQueue.hydrateFromStore((envelope) => queueInstance.restoreDelayed(envelope));
      messageTotal += count;
    }
    logger.info(
      { queues: names.length, messages: messageTotal },
      'QueueService hydrated from durable store',
    );
    return { queues: names.length, messages: messageTotal };
  }

  /**
   * Phase 4.1 — idempotent queue ensure. Returns one of:
   *   - 'created': queue did not exist; created with the requested config.
   *   - 'noop':    queue existed with matching config.
   *   - 'conflict': queue existed with differing config; `conflicts`
   *                 lists per-field deltas. Caller is responsible for
   *                 deciding how to react (delete-and-recreate, update,
   *                 abort, etc).
   *
   * This is the load-bearing primitive that lets event-catalog's
   * DurableTransport.ensureQueue() declare queue configuration
   * idempotently at startup. Callable repeatedly across replicas without
   * generating ConditionalCheck errors or surprise side effects.
   */
  async ensureQueue(request: CreateQueueRequest): Promise<EnsureQueueResponse> {
    if (this.delivery) return this.delivery.ensureQueue(request);
    const { queue_name, configuration } = request;
    const existing = this.queues.get(queue_name);
    if (!existing) {
      const result = await this.createQueue(request);
      return {
        status: 'created',
        queue_url: result.queue_url,
        queue_arn: result.queue_arn,
      };
    }
    const conflicts = this.diffQueueConfig(existing.getConfig(), configuration ?? {});
    if (conflicts.length === 0) {
      return {
        status: 'noop',
        queue_url: `/queues/${queue_name}`,
        queue_arn: `arn:message-queue:queue:${queue_name}`,
      };
    }
    return {
      status: 'conflict',
      queue_url: `/queues/${queue_name}`,
      queue_arn: `arn:message-queue:queue:${queue_name}`,
      conflicts,
    };
  }

  /**
   * Compare an incoming partial configuration against an existing
   * QueueConfiguration. Returns per-field deltas for fields the caller
   * explicitly specified that differ from the stored value. Fields the
   * caller omits are ignored (so a minimal PUT body doesn't conflict
   * with defaults applied at creation time).
   */
  private diffQueueConfig(
    current: Readonly<QueueConfiguration>,
    requested: Partial<QueueConfiguration>,
  ): Array<{ field: string; current: unknown; requested: unknown }> {
    const diff: Array<{ field: string; current: unknown; requested: unknown }> = [];
    const scalars: Array<keyof QueueConfiguration> = [
      'visibility_timeout_seconds',
      'message_retention_period_seconds',
      'max_message_size_bytes',
      'receive_wait_time_seconds',
      'delay_seconds',
      'fifo_queue',
      'content_based_deduplication',
      'deduplication_scope',
      'fifo_throughput_limit',
    ];
    for (const f of scalars) {
      if (requested[f] !== undefined && current[f] !== requested[f]) {
        diff.push({ field: f, current: current[f], requested: requested[f] });
      }
    }
    if (requested.redrive_policy !== undefined) {
      const cur = current.redrive_policy;
      const req = requested.redrive_policy;
      if (JSON.stringify(cur) !== JSON.stringify(req)) {
        diff.push({ field: 'redrive_policy', current: cur, requested: req });
      }
    }
    return diff;
  }

  async deleteQueue(request: DeleteQueueRequest): Promise<DeleteQueueResponse> {
    if (this.delivery) return this.delivery.deleteQueue(request.queue_name);
    return this.forwardOrHandle(
      request.queue_name,
      'queue:deleteQueue',
      request,
      async () => {
        const { queue_name } = request;

        const queueInstance = this.queues.get(queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${queue_name} does not exist`);
        }

        this.queues.delete(queue_name);
        await queueInstance.shutdown();

        // Best-effort durable cleanup: remove config + all messages.
        if (this.useDurableStore) {
          try {
            await this.messageStore.deleteQueue(queue_name);
          } catch (err) {
            logger.warn({ queue_name, err }, 'Durable deleteQueue failed; TTL will reap');
          }
        }

        // Phase 2: also clear durable leases for this queue.
        try {
          await this.leaseStore.clearQueue(queue_name);
        } catch (err) {
          logger.warn({ queue_name, err }, 'Durable lease clearQueue failed; TTL will reap');
        }

        // Phase 3: clear durable DLQ rows for the deleted queue.
        try {
          await this.dlqStore.clearDlqRecords(queue_name);
        } catch (err) {
          logger.warn({ queue_name, err }, 'Durable DLQ clearDlqRecords failed; TTL will reap');
        }

        // Phase 6: clear durable metadata row.
        if (this.useDurableMetadata) {
          try {
            await this.queueMetadataStore.delete(queue_name);
          } catch (err) {
            logger.warn({ queue_name, err }, 'QueueMetadataStore delete failed (non-fatal)');
          }
        }

        logger.info({ queue_name }, 'Queue deleted');

        return { success: true };
      }
    );
  }

  async sendMessage(request: SendMessageRequest): Promise<SendMessageResponse> {
    if (this.delivery) return this.delivery.sendMessage(request);
    return this.forwardOrHandle(
      request.queue_name,
      'queue:sendMessage',
      request,
      async () => {
        const queueInstance = this.queues.get(request.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${request.queue_name} does not exist`);
        }
        // P5 Phase 1 — hard depth quota gate (max_depth). Must run before
        // the backpressure gate so a hard cap produces a distinct 429 body.
        this.checkMaxDepth(request.queue_name, queueInstance);
        // P5.3 — backpressure gate. Reject before enqueue when the
        // queue is over its configured depth threshold so callers can
        // back off with jittered retry rather than overflowing.
        this.checkBackpressure(request.queue_name, queueInstance);
        const result = await queueInstance.sendMessage(request);
        // Fire queue_depth_exceeded webhooks asynchronously after send.
        const depth = queueInstance.approximateMessageCount();
        webhookManager.triggerEvent(request.queue_name, 'queue_depth_exceeded', {
          queue_depth: depth,
        }).catch(() => {});
        // P5 Phase 2 — per-queue audit trail (fire-and-forget).
        queueAuditLog.append({
          queueId: request.queue_name,
          operation: 'enqueue',
          messageId: result.message_id,
          producerId: request.producer_id,
          depth,
          timestamp: new Date().toISOString(),
        });
        return result;
      }
    );
  }

  // Webhook management — thin delegation to the module-level webhookManager.

  createWebhook(
    queueName: string,
    url: string,
    events: WebhookEventType[],
    options?: { dlqThreshold?: number; queueDepthThreshold?: number }
  ): string {
    this.requireLegacyOperation('createWebhook');
    return webhookManager.createWebhook(queueName, url, events, options);
  }

  getWebhooks(queueName: string): WebhookSubscription[] {
    this.requireLegacyOperation('getWebhooks');
    return webhookManager.getWebhooks(queueName);
  }

  deleteWebhook(queueName: string, webhookId: string): boolean {
    this.requireLegacyOperation('deleteWebhook');
    return webhookManager.deleteWebhook(queueName, webhookId);
  }

  async sendMessageBatch(request: SendMessageBatchRequest): Promise<SendMessageBatchResponse> {
    if (this.delivery) return this.delivery.sendMessageBatch(request);
    return this.forwardOrHandle(
      request.queue_name,
      'queue:sendMessageBatch',
      request,
      async () => {
        const queueInstance = this.queues.get(request.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${request.queue_name} does not exist`);
        }
        // P5 Phase 1 — hard depth quota gate (max_depth).
        this.checkMaxDepth(request.queue_name, queueInstance);
        // P5.3 — same backpressure gate as the single-send path.
        this.checkBackpressure(request.queue_name, queueInstance);
        return queueInstance.sendMessageBatch(request);
      }
    );
  }

  async receiveMessage(request: ReceiveMessageRequest): Promise<ReceiveMessageResponse> {
    if (this.delivery) return this.delivery.receiveMessage(request);
    if (request.subscription !== undefined) throw new DeliveryStoreError('UnsupportedOperation', 'Durable subscription handles cannot select ephemeral delivery');
    return this.forwardOrHandle(
      request.queue_name,
      'queue:receiveMessage',
      request,
      async () => {
        const queueInstance = this.queues.get(request.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${request.queue_name} does not exist`);
        }
        const result = await queueInstance.receiveMessage(request);
        // P5 Phase 2 — audit each dequeued message (fire-and-forget).
        for (const msg of result.messages) {
          queueAuditLog.append({
            queueId: request.queue_name,
            operation: 'dequeue',
            messageId: msg.message_id,
            consumerId: request.consumer_group_id,
            timestamp: new Date().toISOString(),
          });
        }
        return result;
      }
    );
  }

  async deleteMessage(request: DeleteMessageRequest): Promise<DeleteMessageResponse> {
    if (this.delivery) return this.delivery.deleteMessage(request);
    return this.forwardOrHandle(
      request.queue_name,
      'queue:deleteMessage',
      request,
      async () => {
        const queueInstance = this.queues.get(request.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${request.queue_name} does not exist`);
        }
        const result = await queueInstance.deleteMessage(request);
        // P5 Phase 2 — audit the delete (fire-and-forget).
        // receipt_handle is used as the messageId proxy here since the
        // route layer only has the handle; the handle encodes the real ID.
        queueAuditLog.append({
          queueId: request.queue_name,
          operation: 'delete',
          messageId: request.receipt_handle,
          timestamp: new Date().toISOString(),
        });
        return result;
      }
    );
  }

  async changeMessageVisibility(
    request: ChangeMessageVisibilityRequest
  ): Promise<ChangeMessageVisibilityResponse> {
    if (this.delivery) return this.delivery.changeMessageVisibility(request);
    return this.forwardOrHandle(
      request.queue_name,
      'queue:changeMessageVisibility',
      request,
      async () => {
        const queueInstance = this.queues.get(request.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${request.queue_name} does not exist`);
        }
        return queueInstance.changeMessageVisibility(request);
      }
    );
  }

  async getQueueAttributes(
    request: GetQueueAttributesRequest
  ): Promise<GetQueueAttributesResponse> {
    if (this.delivery) return this.delivery.getQueueAttributes(request);
    return this.forwardOrHandle(
      request.queue_name,
      'queue:getQueueAttributes',
      request,
      async () => {
        const queueInstance = this.queues.get(request.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${request.queue_name} does not exist`);
        }
        return queueInstance.getQueueAttributes(request);
      }
    );
  }

  async purgeQueue(request: PurgeQueueRequest): Promise<PurgeQueueResponse> {
    this.requireLegacyOperation('purgeQueue');
    return this.forwardOrHandle(
      request.queue_name,
      'queue:purgeQueue',
      request,
      async () => {
        const queueInstance = this.queues.get(request.queue_name);
        if (!queueInstance) {
          throw new Error(`Queue ${request.queue_name} does not exist`);
        }
        return queueInstance.purgeQueue(request);
      }
    );
  }

  listQueues(prefix?: string): string[] {
    this.requireLegacyOperation('listQueues');
    const queueNames = Array.from(this.queues.keys());
    if (prefix) {
      return queueNames.filter((name) => name.startsWith(prefix));
    }
    return queueNames;
  }

  async setQueueAttributes(
    queueName: string,
    attributes: Partial<QueueConfiguration>
  ): Promise<void> {
    this.requireLegacyOperation('setQueueAttributes');
    const queueInstance = this.queues.get(queueName);
    if (!queueInstance) {
      throw new Error(`Queue ${queueName} does not exist`);
    }

    const currentConfig = queueInstance.getConfig();
    const updatedConfig = { ...currentConfig, ...attributes };

    // Validation
    if (
      updatedConfig.visibility_timeout_seconds < 0 ||
      updatedConfig.visibility_timeout_seconds > 43200
    ) {
      throw new Error('visibility_timeout_seconds must be between 0 and 43200');
    }

    if (
      updatedConfig.message_retention_period_seconds < 60 ||
      updatedConfig.message_retention_period_seconds > 1209600
    ) {
      throw new Error('message_retention_period_seconds must be between 60 and 1209600');
    }

    // Update config (in real implementation, would persist to distributed-core)
    Object.assign(currentConfig, attributes);

    logger.info({ queue_name: queueName, attributes }, 'Queue attributes updated');
  }

  getQueue(queueName: string): QueueInstance | undefined {
    this.requireLegacyOperation('getQueue');
    return this.queues.get(queueName);
  }

  async replayMessages(request: {
    queue_name: string;
    from_offset?: number;
    from_timestamp?: string;
    target_queue_name?: string;
  }): Promise<{ messages_replayed: number }> {
    this.requireLegacyOperation('replayMessages');
    const { queue_name, from_offset, from_timestamp, target_queue_name } = request;

    if (from_offset === undefined && !from_timestamp) {
      throw new Error('Either from_offset or from_timestamp must be specified');
    }

    const sourceQueue = this.queues.get(queue_name);
    if (!sourceQueue) {
      throw new Error(`Queue ${queue_name} does not exist`);
    }

    let targetQueue: QueueInstance | undefined;
    if (target_queue_name) {
      targetQueue = this.queues.get(target_queue_name);
      if (!targetQueue) {
        throw new Error(`Queue ${target_queue_name} does not exist`);
      }
    }

    const replayed = await sourceQueue.replayMessages({
      fromOffset: from_offset,
      fromTimestamp: from_timestamp,
      targetQueue,
    });

    return { messages_replayed: replayed };
  }

  async redriveMessages(request: RedriveMessageRequest): Promise<RedriveMessageResponse> {
    this.requireLegacyOperation('redriveMessages');
    const sourceQueue = this.queues.get(request.source_queue_name);
    if (!sourceQueue) {
      throw new Error(`Queue ${request.source_queue_name} does not exist`);
    }

    const targetQueue = this.queues.get(request.target_queue_name);
    if (!targetQueue) {
      throw new Error(`Queue ${request.target_queue_name} does not exist`);
    }

    // Phase 4.4: replay protection. If the caller supplied an
    // idempotency_key, check the source queue's audit log for a recent
    // matching audit row within the TTL window. The lookup is scoped
    // to source-queue audit rows the operator owns; the audit log is
    // already the canonical record of redrive outcomes, so no separate
    // cache is needed.
    const idempotencyKey = request.idempotency_key;
    if (idempotencyKey !== undefined) {
      const ttlSeconds = parseRedriveIdempotencyTtlSeconds();
      const cutoffMs = Date.now() - ttlSeconds * 1000;
      const recentAudits = await this.dlqStore.listAuditRecords(
        request.source_queue_name,
        100,
      );
      const replay = recentAudits.find(
        (a) =>
          a.idempotencyKey === idempotencyKey && a.auditAtMs >= cutoffMs,
      );
      if (replay) {
        logger.info(
          {
            source: request.source_queue_name,
            audit_id: replay.auditId,
            idempotency_key: idempotencyKey,
            cached_redriven: replay.redrivenCount,
          },
          'Redrive replay served from audit cache',
        );
        return {
          messages_redriven: replay.redrivenCount,
          audit_id: replay.auditId,
          cached: true,
        };
      }
    }

    const maxMessages = request.max_messages ?? 100;
    const minAgeMs = (request.min_age_seconds ?? 0) * 1000;
    let redrivenCount = 0;
    /** Receipt handles we received but won't redrive (too young). */
    const tooYoungHandles: string[] = [];

    for (let i = 0; i < maxMessages; i++) {
      const receiveResponse = await sourceQueue.receiveMessage({
        queue_name: request.source_queue_name,
        max_number_of_messages: 1,
      });

      if (receiveResponse.messages.length === 0) break;

      const message = receiveResponse.messages[0];

      // Phase 3 min-age filter: if the message is too young, change its
      // visibility back to 0 (effectively releasing the lease) so the
      // next redrive run can pick it up. The sent_timestamp is ISO.
      if (minAgeMs > 0) {
        const sentMs = Date.parse(message.sent_timestamp);
        if (!Number.isNaN(sentMs) && Date.now() - sentMs < minAgeMs) {
          tooYoungHandles.push(message.receipt_handle);
          continue;
        }
      }

      // Convert attributes back to message_attributes format
      const messageAttributes: Record<string, MessageAttributeValue> = {};
      if (message.attributes) {
        for (const [key, value] of Object.entries(message.attributes)) {
          messageAttributes[key] = {
            string_value: value,
            data_type: 'String',
          };
        }
      }

      await targetQueue.sendMessage({
        queue_name: request.target_queue_name,
        message_body: message.body,
        message_attributes: messageAttributes,
        message_group_id: message.message_group_id,
      });

      await sourceQueue.deleteMessage({
        queue_name: request.source_queue_name,
        receipt_handle: message.receipt_handle,
      });

      // Phase 3: drop the corresponding DLQ record if it exists. The
      // record's deadAtMs isn't tracked in `Message`; we let the TTL
      // sweep + the InMemoryDlqStore.messageId index handle cleanup by
      // calling deleteDlqRecord with deadAtMs=0 (DDB impl uses messageId
      // for its key but ignores the timestamp — see below).
      // For the inline source-queue redrive path (legacy), the DLQ
      // record cleanup is best-effort.
      try {
        await this.deleteDlqRecordForMessage(request.source_queue_name, message.message_id);
      } catch (err) {
        logger.debug({ messageId: message.message_id, err }, 'DLQ record cleanup failed');
      }

      redrivenCount++;
    }

    // Release the too-young leases by changing visibility to 0 so they
    // become immediately available again.
    for (const handle of tooYoungHandles) {
      try {
        await sourceQueue.changeMessageVisibility({
          queue_name: request.source_queue_name,
          receipt_handle: handle,
          visibility_timeout: 0,
        });
      } catch (err) {
        logger.debug({ handle, err }, 'changeMessageVisibility(0) failed for too-young message');
      }
    }

    // Phase 3: write an audit row.
    const auditId = `audit-${Date.now()}-${Math.floor(Math.random() * 1e9).toString(36)}`;
    const audit: RedriveAuditRecord = {
      auditId,
      sourceQueue: request.source_queue_name,
      targetQueue: request.target_queue_name,
      actor: request.actor ?? 'anonymous',
      requestedMax: maxMessages,
      redrivenCount,
      minAgeSeconds: request.min_age_seconds,
      auditAtMs: Date.now(),
      ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    };
    try {
      await this.dlqStore.putAuditRecord(audit);
      this.metrics.incrementRedriveTotal(request.source_queue_name, 'success');
    } catch (err) {
      this.metrics.incrementRedriveTotal(request.source_queue_name, 'error');
      logger.warn({ err, audit }, 'Redrive audit write failed (non-fatal)');
    }

    logger.info(
      {
        source: request.source_queue_name,
        target: request.target_queue_name,
        count: redrivenCount,
        too_young: tooYoungHandles.length,
        audit_id: auditId,
        actor: audit.actor,
      },
      'Messages redriven'
    );

    const response: RedriveMessageResponse = {
      messages_redriven: redrivenCount,
      audit_id: auditId,
    };
    if (idempotencyKey !== undefined) {
      response.cached = false;
    }
    return response;
  }

  /**
   * P5 Phase 1 — hard depth quota gate. Reads `max_depth` off the
   * QueueInstance config and compares against the total message count
   * (pending + in-flight). Throws QueueDepthExceededError (HTTP 429) when
   * the queue is at or above capacity. No-op when max_depth is absent or 0.
   */
  private checkMaxDepth(queueName: string, queueInstance: QueueInstance): void {
    const maxDepth = queueInstance.getConfig().max_depth ?? 0;
    if (maxDepth <= 0) return;
    const currentDepth = queueInstance.totalMessageCount();
    if (currentDepth < maxDepth) return;
    const retryAfter = computeRetryAfter(currentDepth, maxDepth);
    logger.warn(
      { queueName, currentDepth, maxDepth, retryAfter },
      'QUEUE_DEPTH_EXCEEDED — hard depth quota reached; send rejected',
    );
    // P5 Phase 2 — audit the depth_exceeded rejection (fire-and-forget).
    queueAuditLog.append({
      queueId: queueName,
      operation: 'depth_exceeded',
      depth: currentDepth,
      timestamp: new Date().toISOString(),
    });
    throw new QueueDepthExceededError({ queueId: queueName, currentDepth, maxDepth, retryAfter });
  }

  /**
   * P5.3 — backpressure gate. Reads the queue's
   * `backpressure_threshold` (and optional retry-after) off the
   * QueueInstance config; throws BackpressureError when the
   * approximate depth meets or exceeds the threshold. Bumps the
   * Prometheus counter so operators can dashboard throttling
   * activity. No-op when threshold is absent / 0.
   */
  private checkBackpressure(queueName: string, queueInstance: QueueInstance): void {
    const config = queueInstance.getConfig();
    const threshold = config.backpressure_threshold ?? 0;
    if (threshold <= 0) return;
    const depth = queueInstance.approximateMessageCount();
    if (depth < threshold) return;
    const retryAfterSeconds = Math.max(
      1,
      Math.floor(config.backpressure_retry_after_seconds ?? 5),
    );
    this.metrics.incrementBackpressureEmitted(queueName);
    logger.warn(
      { queueName, depth, threshold, retryAfterSeconds },
      'Backpressure 429 — queue depth at/above threshold',
    );
    throw new BackpressureError({
      queueName,
      observedDepth: depth,
      threshold,
      retryAfterSeconds,
    });
  }

  /**
   * Phase 3 — record a DLQ entry whenever the per-queue DLQ callback
   * fires. Captures failure context (error, attempts, deadAt) for
   * operator observability and feeds the min-age-filtered redrive path.
   */
  private async recordDlqEntry(
    sourceQueueName: string,
    dlqQueueName: string,
    envelope: { id: string; body?: unknown; attemptCount?: number },
  ): Promise<void> {
    // P4.3 — surface the origin event-catalog declaration if the
    // producer stamped EventName / SchemaVersion on system_attributes
    // (QueueInstance does this when SendMessageRequest carries
    // event_name / schema_version).
    const sysAttrs =
      (envelope.body as { system_attributes?: Record<string, string> } | undefined)
        ?.system_attributes ?? {};
    const eventName = sysAttrs.EventName;
    const schemaVersionRaw = sysAttrs.SchemaVersion;
    let eventDeclaration: DlqRecord['eventDeclaration'];
    if (eventName) {
      const parsedVersion =
        schemaVersionRaw !== undefined ? Number(schemaVersionRaw) : undefined;
      eventDeclaration = {
        name: eventName,
        ...(Number.isFinite(parsedVersion) ? { version: parsedVersion as number } : {}),
      };
    }

    const record: DlqRecord = {
      messageId: envelope.id,
      queueName: dlqQueueName,
      sourceQueue: sourceQueueName,
      payload: safeStringify(envelope),
      error: 'Max receive count exceeded',
      attempts: Number(envelope.attemptCount ?? 0),
      deadAtMs: Date.now(),
      ...(eventDeclaration ? { eventDeclaration } : {}),
    };
    try {
      await this.dlqStore.putDlqRecord(record);
    } catch (err) {
      logger.warn(
        { sourceQueueName, dlqQueueName, messageId: record.messageId, err },
        'DLQ record persistence failed (non-fatal)',
      );
    }
  }

  /**
   * Phase 3 — list DLQ records for a queue. Filter by min-age + limit.
   * Direct DlqStore read; the underlying DLQ queue's message bodies are
   * separately drained when the consumer calls
   * `GET /queues/:name/messages` (DLQs are normal queues).
   */
  async listDlqRecords(
    queueName: string,
    opts: { min_age_seconds?: number; limit?: number } = {},
  ): Promise<DlqRecord[]> {
    this.requireLegacyOperation('listDlqRecords');
    return this.dlqStore.listDlqRecords(queueName, {
      minAgeSeconds: opts.min_age_seconds,
      limit: opts.limit,
    });
  }

  /**
   * Phase 3 — list recent redrive audit entries for a source queue.
   */
  async listRedriveAudit(
    sourceQueue: string,
    limit: number = 50,
  ): Promise<RedriveAuditRecord[]> {
    this.requireLegacyOperation('listRedriveAudit');
    return this.dlqStore.listAuditRecords(sourceQueue, limit);
  }

  /**
   * P5 Phase 2 — list per-queue operation audit records (enqueue /
   * dequeue / delete / depth_exceeded), newest-first. Backed by the
   * module-level queueAuditLog singleton (in-memory by default).
   */
  async listQueueAudit(
    queueName: string,
    opts: { limit?: number; before?: string } = {},
  ): Promise<import('./QueueAuditLog.js').QueueAuditRecord[]> {
    this.requireLegacyOperation('listQueueAudit');
    return queueAuditLog.list(queueName, opts);
  }

  /**
   * Best-effort cleanup. The DlqStore key is (queueName, messageId,
   * deadAtMs); we don't know deadAtMs at this call site, so we scan via
   * listDlqRecords for the messageId. Falls back to a no-op silently.
   */
  private async deleteDlqRecordForMessage(
    queueName: string,
    messageId: string,
  ): Promise<void> {
    const recent = await this.dlqStore.listDlqRecords(queueName, { limit: 500 });
    const found = recent.find((r) => r.messageId === messageId);
    if (!found) return;
    await this.dlqStore.deleteDlqRecord(queueName, messageId, found.deadAtMs);
  }

  // Consumer group operations

  /**
   * Explicitly create a consumer group without requiring a member to join.
   * Returns `true` on fresh creation, `false` when the group already existed
   * (409-level result; callers can map accordingly).
   *
   * If `queueName` is provided, the group's shadow queue is registered on
   * that QueueInstance so fan-out is ready before the first join.
   */
  async createConsumerGroup(
    groupId: string,
    strategy: AssignmentStrategy = 'range',
    queueName?: string,
  ): Promise<boolean> {
    this.requireLegacyOperation('createConsumerGroup');
    const created = consumerGroupManager.ensureGroup(groupId, strategy);
    if (created && queueName) {
      const instance = this.queues.get(queueName);
      if (instance) {
        instance.registerConsumerGroup(groupId);
        logger.debug({ groupId, queueName }, 'Fan-out group pre-registered on QueueInstance');
      } else {
        logger.warn({ groupId, queueName }, 'createConsumerGroup: queue not found; fan-out not pre-registered');
      }
    }
    return created;
  }

  /**
   * Force-delete a consumer group regardless of current membership.
   * Returns `true` if the group was found and removed, `false` if it
   * did not exist (404-level result).
   *
   * If `queueName` is provided, the group's shadow queue is unregistered
   * from that QueueInstance so fan-out delivery stops immediately.
   */
  async deleteConsumerGroup(
    groupId: string,
    queueName?: string,
  ): Promise<boolean> {
    this.requireLegacyOperation('deleteConsumerGroup');
    const removed = await consumerGroupManager.removeGroup(groupId);
    if (removed && queueName) {
      const instance = this.queues.get(queueName);
      if (instance) {
        instance.unregisterConsumerGroup(groupId);
        logger.debug({ groupId, queueName }, 'Fan-out group unregistered from QueueInstance (force-delete)');
      }
    }
    return removed;
  }

  async joinConsumerGroup(
    groupId: string,
    consumerId: string,
    strategy: AssignmentStrategy = 'range',
    queueName?: string,
  ): Promise<PartitionAssignment[]> {
    this.requireLegacyOperation('joinConsumerGroup');
    const assignments = await consumerGroupManager.joinGroup(groupId, consumerId, strategy);
    // wave21-a: wire the membership signal to QueueInstance fan-out.
    // When a queue name is provided, register the group's shadow queue on
    // that QueueInstance so new messages are immediately fanned out to it.
    // Idempotent: calling with an already-registered groupId is a no-op.
    if (queueName) {
      const instance = this.queues.get(queueName);
      if (instance) {
        instance.registerConsumerGroup(groupId);
        logger.debug({ groupId, consumerId, queueName }, 'Fan-out group registered on QueueInstance');
      } else {
        logger.warn({ groupId, consumerId, queueName }, 'joinConsumerGroup: queue not found; fan-out not wired');
      }
    }
    return assignments;
  }

  async leaveConsumerGroup(
    groupId: string,
    consumerId: string,
    queueName?: string,
  ): Promise<void> {
    this.requireLegacyOperation('leaveConsumerGroup');
    await consumerGroupManager.leaveGroup(groupId, consumerId);
    // wave21-a: tear down the group's shadow queue when the group becomes
    // empty (i.e. after the last member leaves). This stops fan-out delivery
    // and frees the in-memory shadow queue.
    if (queueName) {
      const instance = this.queues.get(queueName);
      if (instance) {
        const info = consumerGroupManager.getGroupInfo(groupId);
        if (info.consumers.length === 0) {
          instance.unregisterConsumerGroup(groupId);
          logger.debug({ groupId, consumerId, queueName }, 'Fan-out group unregistered from QueueInstance (last member left)');
        }
      }
    }
  }

  async heartbeatConsumerGroup(groupId: string, consumerId: string): Promise<boolean> {
    this.requireLegacyOperation('heartbeatConsumerGroup');
    return await consumerGroupManager.heartbeat(groupId, consumerId);
  }

  getConsumerGroupAssignment(groupId: string, consumerId: string): number[] {
    this.requireLegacyOperation('getConsumerGroupAssignment');
    return consumerGroupManager.getAssignment(groupId, consumerId);
  }

  async commitConsumerGroupOffset(groupId: string, partition: number, offset: number): Promise<void> {
    this.requireLegacyOperation('commitConsumerGroupOffset');
    await consumerGroupManager.commitOffset(groupId, partition, offset);
  }

  async fetchConsumerGroupOffset(groupId: string, partition: number): Promise<number> {
    this.requireLegacyOperation('fetchConsumerGroupOffset');
    return await consumerGroupManager.fetchOffset(groupId, partition);
  }

  async fetchConsumerGroupOffsets(groupId: string): Promise<Map<number, number>> {
    this.requireLegacyOperation('fetchConsumerGroupOffsets');
    return await consumerGroupManager.fetchOffsets(groupId);
  }

  getConsumerGroupInfo(groupId: string): {
    consumers: string[];
    assignments: PartitionAssignment[];
  } {
    this.requireLegacyOperation('getConsumerGroupInfo');
    return consumerGroupManager.getGroupInfo(groupId);
  }

  listConsumerGroups(): { groupId: string; consumerCount: number; assignments: PartitionAssignment[] }[] {
    this.requireLegacyOperation('listConsumerGroups');
    return consumerGroupManager.listGroups();
  }

  async shutdown(timeoutMs?: number): Promise<void> {
    return this.shutdownAll(timeoutMs);
  }

  setQueueSchema(
    queueName: string,
    schema: object,
    opts?: { enforce?: boolean },
  ): void {
    this.requireLegacyOperation('setQueueSchema');
    this.schemaValidator.setSchema(queueName, schema, opts);
  }

  getQueueSchema(queueName: string): object | null {
    this.requireLegacyOperation('getQueueSchema');
    return this.schemaValidator.getSchema(queueName);
  }

  /** P4.2 — true iff schema is set AND enforcement is opt-in enabled. */
  isQueueSchemaEnforced(queueName: string): boolean {
    this.requireLegacyOperation('isQueueSchemaEnforced');
    return this.schemaValidator.isEnforcing(queueName);
  }

  clearQueueSchema(queueName: string): void {
    this.requireLegacyOperation('clearQueueSchema');
    this.schemaValidator.clearSchema(queueName);
  }

  async shutdownAll(timeoutMs?: number): Promise<void> {
    if (this.delivery) { this.delivery.shutdown(); return; }
    // Shutdown all queue instances
    const shutdownPromises = Array.from(this.queues.values()).map((queue) => queue.shutdown());

    if (timeoutMs) {
      try {
        await withTimeout(Promise.all(shutdownPromises), timeoutMs);
      } catch (err) {
        if (!(err instanceof OperationTimeoutError)) {
          throw err;
        }
        // Timeout reached — preserve prior behavior: log and proceed; in-flight
        // shutdown promises continue in the background.
      }
    } else {
      await Promise.all(shutdownPromises);
    }

    logger.info({ queueCount: this.queues.size }, 'All queues shut down');
  }

  /** Stop parked receives before HTTP drain; already accepted writes can finish. */
  beginDrain(): void {
    this.delivery?.beginDrain();
    for (const queue of this.queues.values()) queue.beginDrain();
  }
}

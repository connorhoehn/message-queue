// QueueInstance — per-queue state wrapper around BatchedQueue

import {
  type BatchedQueue,
  type Envelope,
  type BatchLease,
  InMemoryDedupStore,
  type DedupStore,
  InMemoryDelayedStore,
  type DelayedStore,
  DelayedSweeper,
  InMemoryDeadLetterQueue,
  type DeadLetterQueue,
} from 'distributed-core';
import { v4 as uuidv4 } from 'uuid';
import crypto from 'crypto';
import { gzip, gunzip } from 'zlib';
import { promisify } from 'util';
import logger from '../logger.js';
import { metricsCollector } from '../api/metrics.js';

const gzipAsync = promisify(gzip);
const gunzipAsync = promisify(gunzip);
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
  private leaseExpirySweepInterval?: NodeJS.Timeout;
  private isShuttingDown = false;

  /**
   * Read-only access to this queue's configuration. Used by
   * QueueService.ensureQueue() (Phase 4.1) to diff against an incoming
   * idempotent PUT request.
   */
  getConfig(): Readonly<QueueConfiguration> {
    return this.config;
  }

  constructor(config: QueueConfiguration, batchedQueue: BatchedQueue<InternalMessage>) {
    this.config = config;
    this.batchedQueue = batchedQueue;
    this.dedupStore = new InMemoryDedupStore();
    this.delayedStore = new InMemoryDelayedStore();
    this.delayedSweeper = new DelayedSweeper({
      store: this.delayedStore,
      onPromote: async (env: Envelope<InternalMessage>) => {
        // Promote to main queue
        await this.batchedQueue.enqueueBatch([env]);
      },
      intervalMs: 1000, // Check every second
      batchSize: 100,
    });
    // Start the sweeper
    this.delayedSweeper.start();

    // Start background lease expiry sweep (runs every 1s)
    this.leaseExpirySweepInterval = setInterval(() => {
      this.recoverExpiredLeases();
    }, 1000);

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
  }

  async sendMessage(request: SendMessageRequest): Promise<SendMessageResponse> {
    if (this.isShuttingDown) {
      throw new Error('Queue is shutting down');
    }

    const {
      message_body,
      message_attributes,
      delay_seconds,
      message_group_id,
      message_deduplication_id,
    } = request;

    // Validate message size
    if (Buffer.byteLength(message_body, 'utf8') > this.config.max_message_size_bytes) {
      throw new Error('Message body exceeds max size');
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

    // Check if compression requested (opt-in via message attribute)
    const shouldCompress =
      message_attributes?.EnableCompression?.string_value === 'true' ||
      message_attributes?.EnableCompression?.string_value === '1';

    let bodyToStore = message_body;
    let compressed = false;
    const originalSize = Buffer.byteLength(message_body, 'utf8');

    // Compress if requested and body > 10KB
    if (shouldCompress && originalSize > 10240) {
      const compressed_buffer = await gzipAsync(Buffer.from(message_body, 'utf8'));
      bodyToStore = compressed_buffer.toString('base64');
      compressed = true;
      const compressedSize = compressed_buffer.length;
      const ratio = originalSize / compressedSize;

      // Track compression metrics
      metricsCollector.incrementCounter('mq_messages_compressed_total', 1);
      metricsCollector.setGauge('mq_compression_ratio', ratio);

      logger.debug(
        { message_id, originalSize, compressedSize, ratio: ratio.toFixed(2) },
        'Message compressed'
      );
    }

    const md5_of_body = crypto.createHash('md5').update(message_body).digest('hex');
    const sent_timestamp = new Date().toISOString();

    const internalMessage: InternalMessage = {
      message_id,
      body: bodyToStore,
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
        ...(compressed && { Compressed: 'true' }),
      },
      md5_of_body,
      sent_timestamp,
      approximate_receive_count: 0,
      message_group_id,
      message_deduplication_id: dedup_id,
    };

    if (this.config.fifo_queue) {
      internalMessage.sequence_number = (++this.sequenceCounter).toString();
    }

    // Handle delay
    const effectiveDelay = delay_seconds ?? this.config.delay_seconds;
    const delayUntilMs = effectiveDelay > 0 ? Date.now() + effectiveDelay * 1000 : undefined;

    // Wrap in Envelope
    const envelope: Envelope<InternalMessage> = {
      id: message_id,
      body: internalMessage,
      attributes: internalMessage.attributes,
      enqueuedAtMs: Date.now(),
      attemptCount: 0,
      groupId: message_group_id,
      dedupKey: dedup_id,
      delayUntilMs,
    };

    // Route to delayed store or main queue
    if (delayUntilMs && delayUntilMs > Date.now()) {
      this.delayedStore.add(envelope);
    } else {
      const result = await this.batchedQueue.enqueueBatch([envelope]);
      if (result.failed.length > 0) {
        throw new Error(result.failed[0].reason);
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

  private recoverExpiredLeases(): void {
    const now = Date.now();
    const bq = this.batchedQueue as any;
    const inflight: Map<string, any> = bq.inflight;
    if (!inflight) return;

    for (const [id, lease] of inflight) {
      if (lease.leaseExpiresAtMs <= now) {
        inflight.delete(id);
        lease.envelope.attemptCount = (lease.envelope.attemptCount ?? 0) + 1;
        bq.pending.push(lease.envelope);
        // Keep receipt handle entry for expiry checking in delete/changeVisibility
        // Don't delete it here - let the operation methods check expiry and clean up
      }
    }
  }

  async receiveMessage(request: ReceiveMessageRequest): Promise<ReceiveMessageResponse> {
    if (this.isShuttingDown) {
      throw new Error('Queue is shutting down');
    }

    const maxMessages = request.max_number_of_messages ?? 1;
    const visibilityTimeout =
      request.visibility_timeout ?? this.config.visibility_timeout_seconds;

    const messages: Message[] = [];

    // Recover expired leases (visibility timeout expiry)
    this.recoverExpiredLeases();

    // FIFO queues: only one message per group at a time
    const processedGroups = new Set<string>();

    // For FIFO queues, scan one at a time to find messages from different groups
    // while preserving queue order. For standard queues, lease the batch at once.
    let leases: Array<BatchLease<InternalMessage>>;
    if (this.config.fifo_queue) {
      leases = [];
      const bq = this.batchedQueue as any;
      const pendingCount = bq.pendingCount?.() ?? bq.pending?.length ?? 0;
      const skipped: Array<BatchLease<InternalMessage>> = [];

      for (let i = 0; i < pendingCount && leases.length < maxMessages; i++) {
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
      leases = await this.batchedQueue.leaseBatch('worker', {
        maxMessages,
        durationMs: visibilityTimeout * 1000,
        nowMs: Date.now(),
      });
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
        }
        metricsCollector.incrementMessagesSentToDlq();

        // Complete (remove from main queue)
        await this.batchedQueue.completeBatch([lease]);
        continue;
      }

      // Decompress message body if needed
      let bodyToReturn = internalMessage.body;
      if (internalMessage.system_attributes.Compressed === 'true') {
        try {
          const compressed_buffer = Buffer.from(internalMessage.body, 'base64');
          const decompressed_buffer = await gunzipAsync(compressed_buffer);
          bodyToReturn = decompressed_buffer.toString('utf8');
        } catch (err) {
          logger.error(
            { message_id: internalMessage.message_id, error: err },
            'Failed to decompress message'
          );
          throw new Error('Failed to decompress message');
        }
      }

      // Generate receipt handle with expiry tracking
      const receipt_handle = uuidv4();
      const expiresAtMs = Date.now() + visibilityTimeout * 1000;
      this.receiptHandles.set(receipt_handle, { lease, expiresAtMs });

      messages.push({
        ...internalMessage,
        body: bodyToReturn,
        approximate_receive_count,
        receipt_handle,
      });

      logger.debug(
        { message_id: internalMessage.message_id, queue: this.config.queue_name },
        'Message received'
      );
    }

    return { messages };
  }

  async deleteMessage(request: DeleteMessageRequest): Promise<DeleteMessageResponse> {
    if (this.isShuttingDown) {
      throw new Error('Queue is shutting down');
    }

    const { receipt_handle } = request;

    const entry = this.receiptHandles.get(receipt_handle);
    if (!entry) {
      throw new Error('Invalid receipt handle');
    }

    // Check if handle has expired
    if (Date.now() > entry.expiresAtMs) {
      this.receiptHandles.delete(receipt_handle);
      throw new Error('Receipt handle expired');
    }

    const lease = entry.lease;
    const internalMessage = lease.envelope.body;

    // Release FIFO group lock
    if (this.config.fifo_queue && internalMessage.message_group_id) {
      this.fifoGroupLocks.delete(internalMessage.message_group_id);
    }

    // Complete the lease (removes from queue)
    await this.batchedQueue.completeBatch([lease]);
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
    if (this.isShuttingDown) {
      throw new Error('Queue is shutting down');
    }

    const { receipt_handle, visibility_timeout } = request;

    const entry = this.receiptHandles.get(receipt_handle);
    if (!entry) {
      throw new Error('Invalid receipt handle');
    }

    // Check if handle has expired
    if (Date.now() > entry.expiresAtMs) {
      this.receiptHandles.delete(receipt_handle);
      throw new Error('Receipt handle expired');
    }

    const lease = entry.lease;

    // BatchedQueue doesn't support changing visibility directly
    // We nack the message and re-lease it with new timeout
    await this.batchedQueue.nackBatch([lease], { retry: true });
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
      const expiresAtMs = Date.now() + visibility_timeout * 1000;
      this.receiptHandles.set(newReceiptHandle, { lease: newLeases[0], expiresAtMs });
    }

    logger.debug(
      { message_id: lease.envelope.body.message_id, queue: this.config.queue_name },
      'Visibility timeout changed'
    );

    return { success: true, new_receipt_handle: newReceiptHandle };
  }

  async getQueueAttributes(
    _request: GetQueueAttributesRequest
  ): Promise<GetQueueAttributesResponse> {
    // InMemoryBatchedQueue exposes pendingCount() and inflightCount()
    const batchedQueue = this.batchedQueue as any;
    const pendingCount = batchedQueue.pendingCount?.() ?? 0;
    const inflightCount = batchedQueue.inflightCount?.() ?? 0;

    return {
      attributes: {
        QueueArn: `arn:message-queue:queue:${this.config.queue_name}`,
        ApproximateNumberOfMessages: pendingCount.toString(),
        ApproximateNumberOfMessagesNotVisible: inflightCount.toString(),
        VisibilityTimeout: this.config.visibility_timeout_seconds.toString(),
        MessageRetentionPeriod: this.config.message_retention_period_seconds.toString(),
        MaximumMessageSize: this.config.max_message_size_bytes.toString(),
      },
    };
  }

  async purgeQueue(_request: PurgeQueueRequest): Promise<PurgeQueueResponse> {
    if (this.isShuttingDown) {
      throw new Error('Queue is shutting down');
    }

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

  deleteExpiredMessages(_retentionMs: number): number {
    // BatchedQueue doesn't expose internal message iteration
    // Retention sweeping should be implemented in distributed-core itself
    return 0;
  }

  async shutdown(): Promise<void> {
    this.isShuttingDown = true;

    // Stop the delayed sweeper
    await this.delayedSweeper.stop();

    // Stop lease expiry sweep
    if (this.leaseExpirySweepInterval) {
      clearInterval(this.leaseExpirySweepInterval);
      this.leaseExpirySweepInterval = undefined;
    }
  }

  getDLQ(): DeadLetterQueue<InternalMessage> | undefined {
    return this.deadLetterQueue;
  }

  setDlqCallback(cb: (envelope: Envelope<InternalMessage>) => Promise<void>): void {
    this.dlqCallback = cb;
  }

  async enqueueRaw(envelope: Envelope<InternalMessage>): Promise<void> {
    const copy = { ...envelope, attemptCount: 0 };
    await this.batchedQueue.enqueueBatch([copy]);
  }
}

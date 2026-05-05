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
import { EventEmitter } from 'events';
import logger from '../logger.js';
import { metricsCollector } from '../api/metrics.js';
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

interface ProducerState {
  producerId: string;
  highestSequence: number;
  lastActiveMs: number;
  messageIds: Map<number, string>; // sequence -> message_id
}

export class QueueInstance extends EventEmitter {
  private config: QueueConfiguration;
  private batchedQueue: BatchedQueue<InternalMessage>;
  private receiptHandles: Map<string, BatchLease<InternalMessage>> = new Map(); // receipt_handle -> lease
  private sequenceCounter = 0;
  private lastPurgeTimestamp = 0;
  private dedupStore: DedupStore;
  private delayedStore: DelayedStore<InternalMessage>;
  private delayedSweeper: DelayedSweeper<InternalMessage>;
  private deadLetterQueue?: DeadLetterQueue<InternalMessage>;
  private fifoGroupLocks: Map<string, boolean> = new Map(); // group_id -> locked
  private dlqCallback?: (envelope: Envelope<InternalMessage>) => Promise<void>;
  private isShuttingDown = false;
  private dedupCleanupTimer?: NodeJS.Timeout;
  private producerStates: Map<string, ProducerState> = new Map(); // producer_id -> state
  private producerCleanupTimer?: NodeJS.Timeout;

  constructor(config: QueueConfiguration, batchedQueue: BatchedQueue<InternalMessage>) {
    super();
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

    // Start dedup store cleanup sweep (runs every 60s)
    // Calling size() triggers lazy expiry cleanup in InMemoryDedupStore
    if (config.fifo_queue) {
      this.dedupCleanupTimer = setInterval(() => {
        const size = this.dedupStore.size();
        logger.debug(
          { queue: this.config.queue_name, dedupStoreSize: size },
          'Dedup store cleanup sweep'
        );
      }, 60000);
    }

    // Start producer state cleanup (runs every 60s, expires after 5 minutes)
    if (!config.fifo_queue) {
      this.producerCleanupTimer = setInterval(() => {
        const now = Date.now();
        const expiredProducers: string[] = [];
        for (const [producerId, state] of this.producerStates.entries()) {
          if (now - state.lastActiveMs > 300000) { // 5 minutes
            expiredProducers.push(producerId);
          }
        }
        for (const producerId of expiredProducers) {
          this.producerStates.delete(producerId);
        }
        if (expiredProducers.length > 0) {
          logger.debug(
            { queue: this.config.queue_name, expiredCount: expiredProducers.length },
            'Expired producer states cleaned up'
          );
        }
      }, 60000);
    }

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
      producer_id,
      sequence_number,
    } = request;

    // Validate message size
    if (Buffer.byteLength(message_body, 'utf8') > this.config.max_message_size_bytes) {
      throw new Error('Message body exceeds max size');
    }

    // Validate FIFO requirements
    if (this.config.fifo_queue && !message_group_id) {
      throw new Error('message_group_id is required for FIFO queues');
    }

    // Idempotent producer support (standard queues only)
    if (!this.config.fifo_queue && producer_id !== undefined && sequence_number !== undefined) {
      let producerState = this.producerStates.get(producer_id);

      if (!producerState) {
        // First message from this producer
        producerState = {
          producerId: producer_id,
          highestSequence: sequence_number,
          lastActiveMs: Date.now(),
          messageIds: new Map([[sequence_number, uuidv4()]]),
        };
        this.producerStates.set(producer_id, producerState);
      } else {
        // Check sequence number
        if (sequence_number <= producerState.highestSequence) {
          // Duplicate or out-of-order
          const existingMessageId = producerState.messageIds.get(sequence_number);
          if (existingMessageId) {
            // Return the original message ID for exact duplicate
            logger.debug({ producer_id, sequence_number, message_id: existingMessageId }, 'Duplicate send detected');
            return {
              message_id: existingMessageId,
              md5_of_message_body: crypto.createHash('md5').update(message_body).digest('hex'),
            };
          } else {
            // Out-of-order or gap
            throw new Error(`OutOfOrderSequenceException: sequence ${sequence_number} <= ${producerState.highestSequence}`);
          }
        }

        // Accept new message
        const newMessageId = uuidv4();
        producerState.highestSequence = sequence_number;
        producerState.lastActiveMs = Date.now();
        producerState.messageIds.set(sequence_number, newMessageId);

        // Prune old sequences (keep last 100)
        if (producerState.messageIds.size > 100) {
          const sortedSeqs = Array.from(producerState.messageIds.keys()).sort((a, b) => a - b);
          for (let i = 0; i < sortedSeqs.length - 100; i++) {
            producerState.messageIds.delete(sortedSeqs[i]);
          }
        }
      }
    }

    // Generate message ID
    const message_id = this.producerStates.get(producer_id!)?.messageIds.get(sequence_number!) ?? uuidv4();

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
      // Emit event for immediate availability
      this.emit('messageAvailable');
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
    const envelopes: Array<Envelope<InternalMessage>> = [];
    const delayedEnvelopes: Array<Envelope<InternalMessage>> = [];
    const entryMetadata: Array<{ entryId: string; messageId: string; md5: string; sequenceNumber?: string }> = [];

    // Pre-process all entries to build envelopes
    for (const entry of request.entries) {
      try {
        const messageBody = entry.message_body;

        // Validate message size
        if (Buffer.byteLength(messageBody, 'utf8') > this.config.max_message_size_bytes) {
          failed.push({
            id: entry.id,
            sender_fault: true,
            code: 'MessageTooLarge',
            message: 'Message body exceeds max size',
          });
          continue;
        }

        // Validate message schema if configured
        if (this.schemaValidator) {
          const validation = this.schemaValidator.validate(this.config.queue_name, messageBody);
          if (!validation.valid) {
            const errorMsg = validation.errors?.join('; ') || 'Schema validation failed';
            failed.push({
              id: entry.id,
              sender_fault: true,
              code: 'SchemaValidationError',
              message: errorMsg,
            });
            continue;
          }
        }

        // Validate FIFO requirements
        if (this.config.fifo_queue && !entry.message_group_id) {
          failed.push({
            id: entry.id,
            sender_fault: true,
            code: 'InvalidParameterValue',
            message: 'message_group_id is required for FIFO queues',
          });
          continue;
        }

        const message_id = uuidv4();
        let dedup_id = entry.message_deduplication_id;

        // FIFO deduplication
        if (this.config.fifo_queue) {
          if (!dedup_id && this.config.content_based_deduplication) {
            dedup_id = crypto.createHash('md5').update(messageBody).digest('hex');
          } else if (!dedup_id) {
            failed.push({
              id: entry.id,
              sender_fault: true,
              code: 'InvalidParameterValue',
              message: 'message_deduplication_id required when content_based_deduplication is false',
            });
            continue;
          }

          const dedupResult = this.dedupStore.putIfAbsent(dedup_id, message_id, 300000);
          if (!dedupResult.reserved) {
            failed.push({
              id: entry.id,
              sender_fault: false,
              code: 'DuplicateMessage',
              message: 'Message is a duplicate',
            });
            continue;
          }
        }

        const md5_of_body = crypto.createHash('md5').update(messageBody).digest('hex');
        const sent_timestamp = new Date().toISOString();

        const internalMessage: InternalMessage = {
          message_id,
          body: messageBody,
          attributes: entry.message_attributes
            ? Object.fromEntries(
                Object.entries(entry.message_attributes).map(([k, v]) => [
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
          message_group_id: entry.message_group_id,
          message_deduplication_id: dedup_id,
        };

        let sequenceNumber: string | undefined;
        if (this.config.fifo_queue) {
          sequenceNumber = (++this.sequenceCounter).toString();
          internalMessage.sequence_number = sequenceNumber;
        }

        // Handle delay
        const effectiveDelay = entry.delay_seconds ?? this.config.delay_seconds;
        const delayUntilMs = effectiveDelay > 0 ? Date.now() + effectiveDelay * 1000 : undefined;

        // Wrap in Envelope
        const envelope: Envelope<InternalMessage> = {
          id: message_id,
          body: internalMessage,
          attributes: internalMessage.attributes,
          enqueuedAtMs: Date.now(),
          attemptCount: 0,
          groupId: entry.message_group_id,
          dedupKey: dedup_id,
          delayUntilMs,
        };

        // Route to delayed or immediate queue
        if (delayUntilMs && delayUntilMs > Date.now()) {
          delayedEnvelopes.push(envelope);
        } else {
          envelopes.push(envelope);
        }

        entryMetadata.push({
          entryId: entry.id,
          messageId: message_id,
          md5: md5_of_body,
          sequenceNumber,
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

    // Batch enqueue immediate messages
    if (envelopes.length > 0) {
      const result = await this.batchedQueue.enqueueBatch(envelopes);

      // Map results back to entry IDs
      for (const accepted of result.accepted) {
        const metadata = entryMetadata[accepted.index];
        if (metadata) {
          successful.push({
            id: metadata.entryId,
            message_id: metadata.messageId,
            md5_of_message_body: metadata.md5,
            sequence_number: metadata.sequenceNumber,
          });
        }
      }

      for (const failedItem of result.failed) {
        const metadata = entryMetadata[failedItem.index];
        if (metadata) {
          failed.push({
            id: metadata.entryId,
            sender_fault: true,
            code: 'EnqueueFailed',
            message: failedItem.reason,
          });
        }
      }
    }

    // Add delayed messages to delayed store
    for (const envelope of delayedEnvelopes) {
      this.delayedStore.add(envelope);
      const metadata = entryMetadata.find(m => m.messageId === envelope.id);
      if (metadata) {
        successful.push({
          id: metadata.entryId,
          message_id: metadata.messageId,
          md5_of_message_body: metadata.md5,
          sequence_number: metadata.sequenceNumber,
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
        this.receiptHandles.forEach((storedLease, handle) => {
          if (storedLease.envelope.id === id) {
            this.receiptHandles.delete(handle);
          }
        });
      }
    }
  }

  async receiveMessage(request: ReceiveMessageRequest): Promise<ReceiveMessageResponse> {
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
      const batch = await this.batchedQueue.leaseBatch('worker', {
        maxMessages,
        durationMs: visibilityTimeout * 1000,
        nowMs: Date.now(),
      });
      leases = Array.from(batch);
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

        // Preserve original metadata in system_attributes
        const enrichedMessage = {
          ...internalMessage,
          system_attributes: {
            ...internalMessage.system_attributes,
            SourceQueue: this.config.queue_name,
            OriginalSentTimestamp: internalMessage.sent_timestamp,
            OriginalMessageId: internalMessage.message_id,
          },
        };

        const enrichedEnvelope = {
          ...lease.envelope,
          body: enrichedMessage,
        };

        // Move to DLQ
        if (this.dlqCallback) {
          await this.dlqCallback(enrichedEnvelope);
        } else {
          logger.warn(
            { message_id: internalMessage.message_id, queue: this.config.queue_name },
            'DLQ target queue not found, retaining in local DLQ'
          );
        }
        if (this.deadLetterQueue) {
          await this.deadLetterQueue.put(enrichedEnvelope, {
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

      // Generate receipt handle
      const receipt_handle = uuidv4();
      this.receiptHandles.set(receipt_handle, lease);

      messages.push({
        ...internalMessage,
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
    const { receipt_handle } = request;

    const lease = this.receiptHandles.get(receipt_handle);
    if (!lease) {
      throw new Error('Invalid receipt handle');
    }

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
    const { receipt_handle, visibility_timeout } = request;

    const lease = this.receiptHandles.get(receipt_handle);
    if (!lease) {
      throw new Error('Invalid receipt handle');
    }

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

    if (newLeases.length > 0) {
      const newReceiptHandle = uuidv4();
      this.receiptHandles.set(newReceiptHandle, newLeases[0]);
    }

    logger.debug(
      { message_id: lease.envelope.body.message_id, queue: this.config.queue_name },
      'Visibility timeout changed'
    );

    return { success: true };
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

  async shutdown(drainTimeoutMs: number = 30000): Promise<void> {
    this.isShuttingDown = true;
    logger.info({ queue: this.config.queue_name }, 'Queue shutdown initiated');

    // Stop the delayed sweeper
    await this.delayedSweeper.stop();

    // Stop dedup cleanup timer
    if (this.dedupCleanupTimer) {
      clearInterval(this.dedupCleanupTimer);
      this.dedupCleanupTimer = undefined;
    }

    // Stop producer cleanup timer
    if (this.producerCleanupTimer) {
      clearInterval(this.producerCleanupTimer);
      this.producerCleanupTimer = undefined;
    }

    // Wait for in-flight messages to complete or timeout
    const startDrain = Date.now();
    const batchedQueue = this.batchedQueue as any;
    const inflightMap: Map<string, any> | undefined = batchedQueue.inflight;

    if (inflightMap) {
      while (inflightMap.size > 0 && Date.now() - startDrain < drainTimeoutMs) {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }

      // Nack remaining in-flight messages after timeout
      if (inflightMap.size > 0) {
        logger.warn(
          { queue: this.config.queue_name, count: inflightMap.size },
          'Nacking remaining in-flight messages after drain timeout'
        );

        const remainingLeases = Array.from(inflightMap.values());
        try {
          await this.batchedQueue.nackBatch(remainingLeases, { retry: true });
        } catch (err) {
          logger.error(
            { queue: this.config.queue_name, error: err },
            'Error nacking messages during shutdown'
          );
        }
      }
    }

    // Clear receipt handles
    this.receiptHandles.clear();

    // Clear FIFO group locks
    this.fifoGroupLocks.clear();

    logger.info({ queue: this.config.queue_name }, 'Queue shutdown complete');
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

// QueueInstance — per-queue state wrapper around InMemoryBatchedQueue

import { InMemoryBatchedQueue } from 'distributed-core';
import { v4 as uuidv4 } from 'uuid';
import crypto from 'crypto';
import logger from '../logger.js';
import { MessageFilter } from './MessageFilter.js';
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

interface InternalMessage {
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
  visibility_deadline?: number;
  delay_until?: number;
}

export class QueueInstance {
  private config: QueueConfiguration;
  private batchedQueue: InMemoryBatchedQueue;
  private messages: Map<string, InternalMessage> = new Map();
  private receiptHandles: Map<string, string> = new Map(); // receipt_handle -> message_id
  private sequenceCounter = 0;
  private lastPurgeTimestamp = 0;
  private deduplicationCache: Map<string, number> = new Map(); // dedup_id -> timestamp
  private fifoGroupLocks: Map<string, boolean> = new Map(); // group_id -> locked

  constructor(config: QueueConfiguration, batchedQueue: InMemoryBatchedQueue) {
    this.config = config;
    this.batchedQueue = batchedQueue;
  }

  async sendMessage(request: SendMessageRequest): Promise<SendMessageResponse> {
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

    // FIFO deduplication
    let dedup_id = message_deduplication_id;
    if (this.config.fifo_queue) {
      if (!dedup_id && this.config.content_based_deduplication) {
        dedup_id = crypto.createHash('md5').update(message_body).digest('hex');
      } else if (!dedup_id) {
        throw new Error('message_deduplication_id is required when content_based_deduplication is false');
      }

      // Check deduplication cache (5-minute window)
      const now = Date.now();
      const cachedTimestamp = this.deduplicationCache.get(dedup_id);
      if (cachedTimestamp && now - cachedTimestamp < 300000) {
        throw new Error('DuplicateMessage');
      }
      this.deduplicationCache.set(dedup_id, now);
    }

    const message_id = uuidv4();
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
    if (effectiveDelay > 0) {
      internalMessage.delay_until = Date.now() + effectiveDelay * 1000;
    }

    // Store message
    this.messages.set(message_id, internalMessage);

    // Enqueue to distributed-core
    await this.batchedQueue.enqueue({
      id: message_id,
      data: internalMessage,
      delay: effectiveDelay,
    });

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

  async receiveMessage(request: ReceiveMessageRequest): Promise<ReceiveMessageResponse> {
    // Return empty if paused
    if (this.isPaused) {
      return { messages: [] };
    }

    const maxMessages = request.max_number_of_messages ?? 1;
    const visibilityTimeout =
      request.visibility_timeout ?? this.config.visibility_timeout_seconds;

    const messages: Message[] = [];

    // FIFO queues: only one message per group at a time
    const processedGroups = new Set<string>();

    // Dequeue from distributed-core
    for (let i = 0; i < maxMessages; i++) {
      const item = await this.batchedQueue.dequeue();
      if (!item) break;

      const internalMessage = this.messages.get(item.id);
      if (!internalMessage) continue;

      // Check delay
      if (internalMessage.delay_until && Date.now() < internalMessage.delay_until) {
        await this.batchedQueue.enqueue({ id: item.id, data: internalMessage, delay: 1 });
        continue;
      }

      // FIFO group lock check
      if (this.config.fifo_queue && internalMessage.message_group_id) {
        if (this.fifoGroupLocks.get(internalMessage.message_group_id)) {
          await this.batchedQueue.enqueue({ id: item.id, data: internalMessage, delay: 1 });
          continue;
        }
        if (processedGroups.has(internalMessage.message_group_id)) {
          await this.batchedQueue.enqueue({ id: item.id, data: internalMessage, delay: 1 });
          continue;
        }
        this.fifoGroupLocks.set(internalMessage.message_group_id, true);
        processedGroups.add(internalMessage.message_group_id);
      }

      // Check filter expression
      if (request.filter_expression) {
        const matches = MessageFilter.matches(request.filter_expression, internalMessage.attributes);
        if (!matches) {
          // Message doesn't match filter - re-enqueue without consuming
          await this.batchedQueue.enqueue({ id: item.id, data: internalMessage, delay: 0 });
          continue;
        }
      }

      // Update receive count and timestamp
      internalMessage.approximate_receive_count++;
      if (!internalMessage.first_receive_timestamp) {
        internalMessage.first_receive_timestamp = new Date().toISOString();
        internalMessage.system_attributes.ApproximateFirstReceiveTimestamp =
          Date.now().toString();
      }
      internalMessage.system_attributes.ApproximateReceiveCount =
        internalMessage.approximate_receive_count.toString();

      // Check DLQ routing
      if (
        this.config.redrive_policy &&
        internalMessage.approximate_receive_count > this.config.redrive_policy.max_receive_count
      ) {
        logger.info(
          { message_id: internalMessage.message_id, queue: this.config.queue_name },
          'Message moved to DLQ (max receive count exceeded)'
        );
        // In production, this would move to DLQ queue
        // For now, we delete it
        this.messages.delete(internalMessage.message_id);
        continue;
      }

      // Set visibility deadline
      internalMessage.visibility_deadline = Date.now() + visibilityTimeout * 1000;

      // Generate receipt handle
      const receipt_handle = uuidv4();
      this.receiptHandles.set(receipt_handle, internalMessage.message_id);

      messages.push({
        ...internalMessage,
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

    const message_id = this.receiptHandles.get(receipt_handle);
    if (!message_id) {
      throw new Error('Invalid receipt handle');
    }

    const internalMessage = this.messages.get(message_id);

    // Release FIFO group lock
    if (this.config.fifo_queue && internalMessage?.message_group_id) {
      this.fifoGroupLocks.delete(internalMessage.message_group_id);
    }

    this.messages.delete(message_id);
    this.receiptHandles.delete(receipt_handle);

    logger.debug({ message_id, queue: this.config.queue_name }, 'Message deleted');

    return { success: true };
  }

  async changeMessageVisibility(
    request: ChangeMessageVisibilityRequest
  ): Promise<ChangeMessageVisibilityResponse> {
    const { receipt_handle, visibility_timeout } = request;

    const message_id = this.receiptHandles.get(receipt_handle);
    if (!message_id) {
      throw new Error('Invalid receipt handle');
    }

    const internalMessage = this.messages.get(message_id);
    if (!internalMessage) {
      throw new Error('Message not found');
    }

    internalMessage.visibility_deadline = Date.now() + visibility_timeout * 1000;

    logger.debug({ message_id, queue: this.config.queue_name }, 'Visibility timeout changed');

    return { success: true };
  }

  async getQueueAttributes(
    _request: GetQueueAttributesRequest
  ): Promise<GetQueueAttributesResponse> {
    return {
      attributes: {
        QueueArn: `arn:message-queue:queue:${this.config.queue_name}`,
        ApproximateNumberOfMessages: this.messages.size.toString(),
        ApproximateNumberOfMessagesNotVisible: '0',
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

    this.messages.clear();
    this.receiptHandles.clear();
    this.lastPurgeTimestamp = now;

    logger.info({ queue: this.config.queue_name }, 'Queue purged');

    return { success: true };
  }

  getConfig(): QueueConfiguration {
    return this.config;
  }

  deleteExpiredMessages(retentionMs: number): number {
    const now = Date.now();
    const cutoff = now - retentionMs;
    let deleted = 0;

    for (const [messageId, message] of this.messages.entries()) {
      const sentTimestamp = parseInt(message.system_attributes.SentTimestamp, 10);
      if (sentTimestamp < cutoff) {
        this.messages.delete(messageId);
        deleted++;

        // Clean up receipt handles
        for (const [handle, id] of this.receiptHandles.entries()) {
          if (id === messageId) {
            this.receiptHandles.delete(handle);
          }
        }
      }
    }

    return deleted;
  }

  inspect(): {
    total_messages: number;
    in_flight_messages: number;
    oldest_message_age_seconds: number | null;
    stuck_messages: number;
    paused: boolean;
  } {
    const now = Date.now();
    let oldestMessageTimestamp: number | null = null;
    let inFlight = 0;
    let stuck = 0;

    for (const message of this.messages.values()) {
      const sentTimestamp = parseInt(message.system_attributes.SentTimestamp, 10);

      if (!oldestMessageTimestamp || sentTimestamp < oldestMessageTimestamp) {
        oldestMessageTimestamp = sentTimestamp;
      }

      if (message.visibility_deadline) {
        if (message.visibility_deadline > now) {
          inFlight++;
        } else {
          // Visibility expired but message not returned to queue yet
          stuck++;
        }
      }
    }

    return {
      total_messages: this.messages.size,
      in_flight_messages: inFlight,
      oldest_message_age_seconds: oldestMessageTimestamp
        ? Math.floor((now - oldestMessageTimestamp) / 1000)
        : null,
      stuck_messages: stuck,
      paused: this.isPaused,
    };
  }

  pause(): void {
    this.isPaused = true;
  }

  resume(): void {
    this.isPaused = false;
  }

  isPaused = false;
}

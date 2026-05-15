// PriorityQueueInstance — priority queue using multi-bucket approach (10 internal queues)

import type {
  BatchedQueue,
  Envelope,
} from 'distributed-core/messaging-queue';
import type { SchemaValidator } from './SchemaValidator.js';
import { QueueInstance, type InternalMessage } from './QueueInstance.js';
import type {
  QueueConfiguration,
  ReceiveMessageRequest,
  ReceiveMessageResponse,
  SendMessageRequest,
  SendMessageResponse,
} from '../types/index.js';
import logger from '../logger.js';

const MIN_PRIORITY = 1;
const MAX_PRIORITY = 10;
const DEFAULT_PRIORITY = 5;

/**
 * PriorityQueueInstance wraps 10 standard QueueInstance buckets (one per priority level).
 * On send, routes messages to the appropriate bucket based on priority (1-10).
 * On receive, drains from highest priority bucket first (10 → 1).
 */
export class PriorityQueueInstance {
  private config: QueueConfiguration;
  private buckets: Map<number, QueueInstance> = new Map(); // priority -> QueueInstance
  private schemaValidator?: SchemaValidator;

  constructor(
    config: QueueConfiguration,
    batchedQueues: Map<number, BatchedQueue<InternalMessage>>,
    schemaValidator?: SchemaValidator
  ) {
    if (config.queue_type !== 'priority') {
      throw new Error('PriorityQueueInstance requires queue_type: "priority"');
    }

    this.config = config;
    this.schemaValidator = schemaValidator;

    // Create 10 buckets (priority 1-10)
    for (let priority = MIN_PRIORITY; priority <= MAX_PRIORITY; priority++) {
      const batchedQueue = batchedQueues.get(priority);
      if (!batchedQueue) {
        throw new Error(`Missing BatchedQueue for priority ${priority}`);
      }

      const bucketConfig: QueueConfiguration = {
        ...config,
        queue_name: `${config.queue_name}:p${priority}`,
        queue_type: 'standard', // Each bucket is a standard queue
      };

      this.buckets.set(priority, new QueueInstance(bucketConfig, batchedQueue, schemaValidator));
    }

    logger.info({ queue_name: config.queue_name }, 'Priority queue initialized with 10 buckets');
  }

  async sendMessage(request: SendMessageRequest): Promise<SendMessageResponse> {
    const priority = this.normalizePriority(request.priority);
    const bucket = this.buckets.get(priority)!;

    const response = await bucket.sendMessage({
      ...request,
      queue_name: `${this.config.queue_name}:p${priority}`,
    });

    logger.debug(
      { message_id: response.message_id, priority, queue: this.config.queue_name },
      'Message sent to priority bucket'
    );

    return response;
  }

  async receiveMessage(request: ReceiveMessageRequest): Promise<ReceiveMessageResponse> {
    const maxMessages = request.max_number_of_messages ?? 1;
    const messages: ReceiveMessageResponse['messages'] = [];

    // Drain from highest priority bucket first (10 → 1)
    for (let priority = MAX_PRIORITY; priority >= MIN_PRIORITY && messages.length < maxMessages; priority--) {
      const bucket = this.buckets.get(priority)!;
      const remaining = maxMessages - messages.length;

      const response = await bucket.receiveMessage({
        ...request,
        queue_name: `${this.config.queue_name}:p${priority}`,
        max_number_of_messages: remaining,
        wait_time_seconds: 0, // No long polling on individual buckets
      });

      if (response.messages && response.messages.length > 0) {
        // Restore original queue name (strip :pN suffix)
        const messagesWithOriginalQueue = response.messages.map(msg => ({
          ...msg,
          system_attributes: {
            ...msg.system_attributes,
            Priority: priority.toString(),
          },
        }));
        messages.push(...messagesWithOriginalQueue);
      }
    }

    // If no messages received and long polling requested, delegate to highest bucket
    if (messages.length === 0 && (request.wait_time_seconds ?? 0) > 0) {
      const highestBucket = this.buckets.get(MAX_PRIORITY)!;
      const response = await highestBucket.receiveMessage({
        ...request,
        queue_name: `${this.config.queue_name}:p${MAX_PRIORITY}`,
        max_number_of_messages: maxMessages,
      });

      if (response.messages && response.messages.length > 0) {
        messages.push(...response.messages.map(msg => ({
          ...msg,
          system_attributes: {
            ...msg.system_attributes,
            Priority: MAX_PRIORITY.toString(),
          },
        })));
      }
    }

    return { messages };
  }

  async deleteMessage(request: { receipt_handle: string }): Promise<{ success: boolean }> {
    // Try each bucket until we find the receipt handle
    for (const bucket of this.buckets.values()) {
      try {
        return await bucket.deleteMessage({
          ...request,
          queue_name: bucket.getConfig().queue_name,
        });
      } catch (err) {
        // Receipt handle not in this bucket, try next
        continue;
      }
    }

    throw new Error('Invalid receipt handle: handle does not exist or has expired');
  }

  async changeMessageVisibility(request: {
    receipt_handle: string;
    visibility_timeout: number;
  }): Promise<{ success: boolean; new_receipt_handle?: string }> {
    // Try each bucket until we find the receipt handle
    for (const bucket of this.buckets.values()) {
      try {
        return await bucket.changeMessageVisibility({
          ...request,
          queue_name: bucket.getConfig().queue_name,
        });
      } catch (err) {
        // Receipt handle not in this bucket, try next
        continue;
      }
    }

    throw new Error('Invalid receipt handle: handle does not exist or has expired');
  }

  async getQueueAttributes(_request: any): Promise<any> {
    // Aggregate stats across all buckets
    let totalPending = 0;
    let totalInflight = 0;
    let totalDelayed = 0;
    let totalDLQ = 0;
    let oldestAge = 0;

    for (const bucket of this.buckets.values()) {
      const attrs = await bucket.getQueueAttributes({} as any);
      totalPending += parseInt(attrs.attributes.ApproximateNumberOfMessages || '0', 10);
      totalInflight += parseInt(attrs.attributes.ApproximateNumberOfMessagesNotVisible || '0', 10);
      totalDelayed += parseInt(attrs.attributes.ApproximateNumberOfMessagesDelayed || '0', 10);
      totalDLQ += parseInt(attrs.attributes.ApproximateNumberOfMessagesInDLQ || '0', 10);
      const bucketAge = parseInt(attrs.attributes.ApproximateAgeOfOldestMessage || '0', 10);
      oldestAge = Math.max(oldestAge, bucketAge);
    }

    return {
      attributes: {
        QueueArn: `arn:message-queue:queue:${this.config.queue_name}`,
        ApproximateNumberOfMessages: totalPending.toString(),
        ApproximateNumberOfMessagesNotVisible: totalInflight.toString(),
        ApproximateNumberOfMessagesDelayed: totalDelayed.toString(),
        ApproximateNumberOfMessagesInDLQ: totalDLQ.toString(),
        ApproximateAgeOfOldestMessage: oldestAge.toString(),
        MaxInflightMessages: this.config.max_inflight_messages.toString(),
        VisibilityTimeout: this.config.visibility_timeout_seconds.toString(),
        MessageRetentionPeriod: this.config.message_retention_period_seconds.toString(),
        MaximumMessageSize: this.config.max_message_size_bytes.toString(),
        QueueType: 'priority',
      },
    };
  }

  async purgeQueue(_request: any): Promise<{ success: boolean }> {
    // Purge all buckets
    for (const bucket of this.buckets.values()) {
      await bucket.purgeQueue({} as any);
    }

    logger.info({ queue: this.config.queue_name }, 'Priority queue purged (all buckets)');
    return { success: true };
  }

  async shutdown(): Promise<void> {
    // Shutdown all buckets
    for (const bucket of this.buckets.values()) {
      await bucket.shutdown();
    }
  }

  getConfig(): QueueConfiguration {
    return this.config;
  }

  getDLQ(priority?: number) {
    if (priority !== undefined) {
      const bucket = this.buckets.get(this.normalizePriority(priority));
      return bucket?.getDLQ();
    }

    // Return DLQ from first bucket (they share DLQ config)
    return this.buckets.get(DEFAULT_PRIORITY)?.getDLQ();
  }

  setDlqCallback(cb: (envelope: Envelope<InternalMessage>) => Promise<void>): void {
    // Set callback on all buckets
    for (const bucket of this.buckets.values()) {
      bucket.setDlqCallback(cb);
    }
  }

  inspectDLQ(maxMessages: number = 10): InternalMessage[] {
    // Aggregate DLQ messages from all buckets
    const allMessages: InternalMessage[] = [];
    for (const bucket of this.buckets.values()) {
      allMessages.push(...bucket.inspectDLQ(maxMessages));
      if (allMessages.length >= maxMessages) break;
    }
    return allMessages.slice(0, maxMessages);
  }

  purgeDLQ(): number {
    let totalPurged = 0;
    for (const bucket of this.buckets.values()) {
      totalPurged += bucket.purgeDLQ();
    }
    return totalPurged;
  }

  async redriveMessage(messageId: string): Promise<boolean> {
    // Try each bucket
    for (const bucket of this.buckets.values()) {
      const success = await bucket.redriveMessage(messageId);
      if (success) return true;
    }
    return false;
  }

  getDLQDepth(): number {
    let total = 0;
    for (const bucket of this.buckets.values()) {
      total += bucket.getDLQDepth();
    }
    return total;
  }

  async enqueueRaw(envelope: Envelope<InternalMessage>): Promise<void> {
    const priority = this.normalizePriority(envelope.body.priority);
    const bucket = this.buckets.get(priority)!;
    await bucket.enqueueRaw(envelope);
  }

  private normalizePriority(priority?: number): number {
    if (priority === undefined) return DEFAULT_PRIORITY;
    return Math.max(MIN_PRIORITY, Math.min(MAX_PRIORITY, Math.floor(priority)));
  }
}

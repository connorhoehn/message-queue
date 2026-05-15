// Unit tests for PriorityQueueInstance

import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import { PriorityQueueInstance } from '../PriorityQueueInstance.js';
import type { InternalMessage } from '../QueueInstance.js';
import type { QueueConfiguration } from '../../types/index.js';

describe('PriorityQueueInstance', () => {
  let queueInstance: PriorityQueueInstance;
  const queueName = 'test-priority-queue';

  beforeEach(() => {
    const config: QueueConfiguration = {
      queue_name: queueName,
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      max_inflight_messages: 120000,
      fifo_queue: false,
      content_based_deduplication: false,
      queue_type: 'priority',
    };

    const batchedQueues = new Map<number, any>();
    for (let priority = 1; priority <= 10; priority++) {
      batchedQueues.set(priority, new InMemoryBatchedQueue<InternalMessage>());
    }

    queueInstance = new PriorityQueueInstance(config, batchedQueues);
  });

  afterEach(async () => {
    await queueInstance.shutdown();
  });

  it('should route messages to correct bucket based on priority', async () => {
    // Send messages with different priorities
    const high = await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'high priority',
      priority: 10,
    });

    const medium = await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'medium priority',
      priority: 5,
    });

    const low = await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'low priority',
      priority: 1,
    });

    expect(high.message_id).toBeDefined();
    expect(medium.message_id).toBeDefined();
    expect(low.message_id).toBeDefined();
  });

  it('should receive higher priority messages first', async () => {
    // Send messages in mixed order
    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'low-1',
      priority: 1,
    });

    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'high-10',
      priority: 10,
    });

    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'medium-5',
      priority: 5,
    });

    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'high-9',
      priority: 9,
    });

    // Receive should drain highest priority first
    const receive1 = await queueInstance.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
    });

    expect(receive1.messages).toHaveLength(1);
    expect(receive1.messages![0].body).toBe('high-10');

    const receive2 = await queueInstance.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
    });

    expect(receive2.messages).toHaveLength(1);
    expect(receive2.messages![0].body).toBe('high-9');

    const receive3 = await queueInstance.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
    });

    expect(receive3.messages).toHaveLength(1);
    expect(receive3.messages![0].body).toBe('medium-5');

    const receive4 = await queueInstance.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
    });

    expect(receive4.messages).toHaveLength(1);
    expect(receive4.messages![0].body).toBe('low-1');
  });

  it('should default to priority 5 when not specified', async () => {
    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'default priority',
    });

    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'low priority',
      priority: 1,
    });

    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'high priority',
      priority: 10,
    });

    // Receive order: 10 → 5 (default) → 1
    const r1 = await queueInstance.receiveMessage({ queue_name: queueName, max_number_of_messages: 1 });
    expect(r1.messages![0].body).toBe('high priority');

    const r2 = await queueInstance.receiveMessage({ queue_name: queueName, max_number_of_messages: 1 });
    expect(r2.messages![0].body).toBe('default priority');

    const r3 = await queueInstance.receiveMessage({ queue_name: queueName, max_number_of_messages: 1 });
    expect(r3.messages![0].body).toBe('low priority');
  });

  it('should normalize out-of-bounds priority values', async () => {
    // Priority too high (should clamp to 10)
    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'clamped-high',
      priority: 100,
    });

    // Priority too low (should clamp to 1)
    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'clamped-low',
      priority: -5,
    });

    // Receive order: 10 (clamped from 100) → 1 (clamped from -5)
    const r1 = await queueInstance.receiveMessage({ queue_name: queueName, max_number_of_messages: 1 });
    expect(r1.messages![0].body).toBe('clamped-high');

    const r2 = await queueInstance.receiveMessage({ queue_name: queueName, max_number_of_messages: 1 });
    expect(r2.messages![0].body).toBe('clamped-low');
  });

  it('should support batch receives across multiple priority buckets', async () => {
    // Send 5 messages across different priorities
    for (let i = 1; i <= 5; i++) {
      await queueInstance.sendMessage({
        queue_name: queueName,
        message_body: `msg-priority-${i}`,
        priority: i,
      });
    }

    // Receive all 5 at once
    const receive = await queueInstance.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 5,
    });

    expect(receive.messages).toHaveLength(5);

    // Should be ordered by priority (5 → 4 → 3 → 2 → 1)
    expect(receive.messages![0].body).toBe('msg-priority-5');
    expect(receive.messages![1].body).toBe('msg-priority-4');
    expect(receive.messages![2].body).toBe('msg-priority-3');
    expect(receive.messages![3].body).toBe('msg-priority-2');
    expect(receive.messages![4].body).toBe('msg-priority-1');
  });

  it('should aggregate queue attributes across all buckets', async () => {
    // Send messages to different buckets
    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'high',
      priority: 10,
    });

    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'medium',
      priority: 5,
    });

    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'low',
      priority: 1,
    });

    const attrs = await queueInstance.getQueueAttributes({} as any);

    expect(attrs.attributes.QueueType).toBe('priority');
    expect(parseInt(attrs.attributes.ApproximateNumberOfMessages, 10)).toBe(3);
  });

  it('should purge all buckets when purgeQueue is called', async () => {
    // Send messages to different buckets
    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'high',
      priority: 10,
    });

    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'low',
      priority: 1,
    });

    const beforeAttrs = await queueInstance.getQueueAttributes({} as any);
    expect(parseInt(beforeAttrs.attributes.ApproximateNumberOfMessages, 10)).toBe(2);

    // Purge
    await queueInstance.purgeQueue({} as any);

    const afterAttrs = await queueInstance.getQueueAttributes({} as any);
    expect(parseInt(afterAttrs.attributes.ApproximateNumberOfMessages, 10)).toBe(0);
  });

  it('should delete messages by receipt handle across buckets', async () => {
    await queueInstance.sendMessage({
      queue_name: queueName,
      message_body: 'test',
      priority: 7,
    });

    const receive = await queueInstance.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
    });

    expect(receive.messages).toHaveLength(1);
    const receiptHandle = receive.messages![0].receipt_handle!;

    // Delete by receipt handle (should search buckets)
    const deleteResponse = await queueInstance.deleteMessage({ receipt_handle: receiptHandle });
    expect(deleteResponse.success).toBe(true);

    // Verify message no longer available
    const receive2 = await queueInstance.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
    });

    expect(receive2.messages).toHaveLength(0);
  });
});

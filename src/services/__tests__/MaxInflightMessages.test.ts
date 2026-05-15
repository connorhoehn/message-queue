import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';

describe('Max Inflight Messages', () => {
  let queue: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  let config: QueueConfiguration;

  beforeEach(() => {
    config = {
      queue_name: 'test-max-inflight',
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      max_inflight_messages: 5,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      fifo_queue: false,
      content_based_deduplication: false,
    };
    batchedQueue = new InMemoryBatchedQueue();
    queue = new QueueInstance(config, batchedQueue);
  });

  afterEach(async () => {
    await queue.shutdown();
  });

  it('should enforce max in-flight limit when receiving messages', async () => {
    // Send 10 messages
    for (let i = 0; i < 10; i++) {
      await queue.sendMessage({
        queue_name: 'test-max-inflight',
        message_body: `message ${i}`,
      });
    }

    // Try to receive 10 messages, should only get 5 (the limit)
    const result = await queue.receiveMessage({
      queue_name: 'test-max-inflight',
      max_number_of_messages: 10,
    });

    expect(result.messages).toHaveLength(5);

    // Verify remaining 5 are still in pending
    const attrs = await queue.getQueueAttributes({ queue_name: 'test-max-inflight' });
    expect(attrs.attributes.ApproximateNumberOfMessages).toBe('5');
    expect(attrs.attributes.ApproximateNumberOfMessagesNotVisible).toBe('5');
  });

  it('should return empty when in-flight limit is reached', async () => {
    // Send 5 messages
    for (let i = 0; i < 5; i++) {
      await queue.sendMessage({
        queue_name: 'test-max-inflight',
        message_body: `message ${i}`,
      });
    }

    // Receive all 5 (hitting the limit)
    const result1 = await queue.receiveMessage({
      queue_name: 'test-max-inflight',
      max_number_of_messages: 10,
    });

    expect(result1.messages).toHaveLength(5);

    // Try to receive again - should get 0 because limit is reached
    const result2 = await queue.receiveMessage({
      queue_name: 'test-max-inflight',
      max_number_of_messages: 10,
    });

    expect(result2.messages).toHaveLength(0);
  });

  it('should allow receiving after deleting messages', async () => {
    // Send 10 messages
    for (let i = 0; i < 10; i++) {
      await queue.sendMessage({
        queue_name: 'test-max-inflight',
        message_body: `message ${i}`,
      });
    }

    // Receive 5 (hits limit)
    const result1 = await queue.receiveMessage({
      queue_name: 'test-max-inflight',
      max_number_of_messages: 10,
    });

    expect(result1.messages).toHaveLength(5);

    // Delete 2 messages
    await queue.deleteMessage({
      queue_name: 'test-max-inflight',
      receipt_handle: result1.messages[0].receipt_handle,
    });
    await queue.deleteMessage({
      queue_name: 'test-max-inflight',
      receipt_handle: result1.messages[1].receipt_handle,
    });

    // Now we should be able to receive 2 more (freed up 2 slots)
    const result2 = await queue.receiveMessage({
      queue_name: 'test-max-inflight',
      max_number_of_messages: 10,
    });

    expect(result2.messages).toHaveLength(2);

    // Total in-flight should still be 5 (3 from first batch + 2 new)
    const attrs = await queue.getQueueAttributes({ queue_name: 'test-max-inflight' });
    expect(attrs.attributes.ApproximateNumberOfMessagesNotVisible).toBe('5');
  });

  it('should include inflight saturation in queue attributes', async () => {
    // Send 5 messages
    for (let i = 0; i < 5; i++) {
      await queue.sendMessage({
        queue_name: 'test-max-inflight',
        message_body: `message ${i}`,
      });
    }

    // No messages in-flight yet
    let attrs = await queue.getQueueAttributes({ queue_name: 'test-max-inflight' });
    expect(attrs.attributes.MaxInflightMessages).toBe('5');
    expect(attrs.attributes.InflightSaturationPercent).toBe('0.00');

    // Receive 3 messages (60% saturation)
    await queue.receiveMessage({
      queue_name: 'test-max-inflight',
      max_number_of_messages: 3,
    });

    attrs = await queue.getQueueAttributes({ queue_name: 'test-max-inflight' });
    expect(attrs.attributes.InflightSaturationPercent).toBe('60.00');

    // Receive 2 more (100% saturation)
    await queue.receiveMessage({
      queue_name: 'test-max-inflight',
      max_number_of_messages: 2,
    });

    attrs = await queue.getQueueAttributes({ queue_name: 'test-max-inflight' });
    expect(attrs.attributes.InflightSaturationPercent).toBe('100.00');
  });

  it('should respect max inflight with default of 120000', async () => {
    const largeConfig: QueueConfiguration = {
      queue_name: 'test-large-inflight',
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      max_inflight_messages: 120000,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      fifo_queue: false,
      content_based_deduplication: false,
    };
    const largeBatchedQueue = new InMemoryBatchedQueue();
    const largeQueue = new QueueInstance(largeConfig, largeBatchedQueue);

    // Send 100 messages
    for (let i = 0; i < 100; i++) {
      await largeQueue.sendMessage({
        queue_name: 'test-large-inflight',
        message_body: `message ${i}`,
      });
    }

    // Should be able to receive all 100 (well under the 120k limit)
    const result = await largeQueue.receiveMessage({
      queue_name: 'test-large-inflight',
      max_number_of_messages: 10,
    });

    expect(result.messages.length).toBeGreaterThan(0);

    await largeQueue.shutdown();
  });
});

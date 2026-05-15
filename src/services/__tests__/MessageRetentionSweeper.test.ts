import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';

describe('Message Retention Sweeper', () => {
  let queue: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  let config: QueueConfiguration;

  beforeEach(() => {
    config = {
      queue_name: 'test-retention',
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 3, // 3 seconds for fast testing
      max_message_size_bytes: 262144,
      max_inflight_messages: 120000,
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

  it.skip('should remove messages older than retention period via sweeper (slow test)', async () => {
    // Send 3 messages
    await queue.sendMessage({
      queue_name: 'test-retention',
      message_body: 'message 1',
    });
    await queue.sendMessage({
      queue_name: 'test-retention',
      message_body: 'message 2',
    });
    await queue.sendMessage({
      queue_name: 'test-retention',
      message_body: 'message 3',
    });

    // Verify all 3 are in queue
    const bq = batchedQueue as any;
    expect(bq.pending.length).toBe(3);

    // Wait for retention period + sweeper interval (60s + buffer)
    // Since sweeper runs every 60s, we need to wait that long
    await new Promise((resolve) => setTimeout(resolve, 65000));

    // All messages should be removed by retention sweeper
    expect(bq.pending.length).toBe(0);
  }, 70000); // 70s test timeout

  it.skip('should remove only expired messages, keep fresh ones (slow test)', async () => {
    // Send initial message
    await queue.sendMessage({
      queue_name: 'test-retention',
      message_body: 'old message',
    });

    // Wait for half the retention period
    await new Promise((resolve) => setTimeout(resolve, 1500));

    // Send a fresh message
    await queue.sendMessage({
      queue_name: 'test-retention',
      message_body: 'fresh message',
    });

    // Wait for first message to expire (but not second) + sweeper interval
    await new Promise((resolve) => setTimeout(resolve, 63000));

    const bq = batchedQueue as any;
    expect(bq.pending.length).toBe(1);
    expect(bq.pending[0].body.body).toBe('fresh message');
  }, 70000);

  it('should allow manual expiry via deleteExpiredMessages', async () => {
    await queue.sendMessage({
      queue_name: 'test-retention',
      message_body: 'test message',
    });

    const bq = batchedQueue as any;
    expect(bq.pending.length).toBe(1);

    // Wait for retention period
    await new Promise((resolve) => setTimeout(resolve, 3100));

    // Manually trigger expiry (bypass sweeper)
    const removed = queue.deleteExpiredMessages(3000);
    expect(removed).toBe(1);
    expect(bq.pending.length).toBe(0);
  });

  it('should not remove messages within retention period', async () => {
    await queue.sendMessage({
      queue_name: 'test-retention',
      message_body: 'fresh message',
    });

    // Immediately check expiry
    const removed = queue.deleteExpiredMessages(3000);
    expect(removed).toBe(0);

    const bq = batchedQueue as any;
    expect(bq.pending.length).toBe(1);
  });

  it('should handle empty queue gracefully', async () => {
    const removed = queue.deleteExpiredMessages(3000);
    expect(removed).toBe(0);
  });

  it.skip('should stop sweeper on shutdown (slow test)', async () => {
    await queue.sendMessage({
      queue_name: 'test-retention',
      message_body: 'test message',
    });

    await queue.shutdown();

    // Wait past retention period + sweeper interval
    await new Promise((resolve) => setTimeout(resolve, 65000));

    // Message should NOT be removed since sweeper is stopped
    const bq = batchedQueue as any;
    expect(bq.pending.length).toBe(1);
  }, 70000);
});

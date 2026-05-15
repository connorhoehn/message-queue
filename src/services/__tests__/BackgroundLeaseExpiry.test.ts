import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';

describe('Background Lease Expiry Sweep', () => {
  let queue: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  let config: QueueConfiguration;

  beforeEach(() => {
    config = {
      queue_name: 'test-lease-sweep',
      visibility_timeout_seconds: 1, // Short timeout for testing
      message_retention_period_seconds: 345600,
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

  it('should automatically recover expired leases without receiveMessage call', async () => {
    // Send a message
    await queue.sendMessage({
      queue_name: 'test-lease-sweep',
      message_body: 'test message',
    });

    // Receive it (creates lease)
    const result1 = await queue.receiveMessage({
      queue_name: 'test-lease-sweep',
      max_number_of_messages: 1,
    });

    expect(result1.messages).toHaveLength(1);

    // Check that message is in-flight
    const bq = batchedQueue as any;
    expect(bq.inflightCount()).toBe(1);
    expect(bq.pendingCount()).toBe(0);

    // Wait for visibility timeout + sweep interval
    await new Promise((resolve) => setTimeout(resolve, 2500));

    // Background sweep should have moved it back to pending
    // WITHOUT calling receiveMessage
    expect(bq.inflightCount()).toBe(0);
    expect(bq.pendingCount()).toBe(1);

    // Now we can receive it again
    const result2 = await queue.receiveMessage({
      queue_name: 'test-lease-sweep',
      max_number_of_messages: 1,
    });

    expect(result2.messages).toHaveLength(1);
    expect(result2.messages[0].body).toBe('test message');
    expect(result2.messages[0].approximate_receive_count).toBe(2);
  });

  it('should clean up stale receipt handles during sweep', async () => {
    // Send a message
    await queue.sendMessage({
      queue_name: 'test-lease-sweep',
      message_body: 'test message',
    });

    // Receive it
    const result1 = await queue.receiveMessage({
      queue_name: 'test-lease-sweep',
      max_number_of_messages: 1,
    });

    expect(result1.messages).toHaveLength(1);
    const receiptHandle = result1.messages[0].receipt_handle;

    // Receipt handle should be valid now
    const queueInstance = queue as any;
    expect(queueInstance.receiptHandles.has(receiptHandle)).toBe(true);

    // Wait for lease to expire and sweep to run
    await new Promise((resolve) => setTimeout(resolve, 2500));

    // Receipt handle should be cleaned up
    expect(queueInstance.receiptHandles.has(receiptHandle)).toBe(false);
  });

  it('should handle multiple expired leases in one sweep', async () => {
    // Send 3 messages
    for (let i = 0; i < 3; i++) {
      await queue.sendMessage({
        queue_name: 'test-lease-sweep',
        message_body: `message ${i}`,
      });
    }

    // Receive all 3
    const result1 = await queue.receiveMessage({
      queue_name: 'test-lease-sweep',
      max_number_of_messages: 10,
    });

    expect(result1.messages).toHaveLength(3);

    // All should be in-flight
    const bq = batchedQueue as any;
    expect(bq.inflightCount()).toBe(3);

    // Wait for expiry
    await new Promise((resolve) => setTimeout(resolve, 2500));

    // All should be back in pending
    expect(bq.inflightCount()).toBe(0);
    expect(bq.pendingCount()).toBe(3);
  });

  it(
    'should increment attemptCount on each expiry recovery',
    async () => {
      // Send a message
      await queue.sendMessage({
        queue_name: 'test-lease-sweep',
        message_body: 'test message',
      });

      // Receive, let expire, receive again 3 times
      for (let i = 1; i <= 3; i++) {
        const result = await queue.receiveMessage({
          queue_name: 'test-lease-sweep',
          max_number_of_messages: 1,
        });

        expect(result.messages).toHaveLength(1);
        expect(result.messages[0].approximate_receive_count).toBe(i);

        if (i < 3) {
          // Wait for expiry
          await new Promise((resolve) => setTimeout(resolve, 2500));
        }
      }
    },
    10000
  ); // 10s timeout

  it('should not interfere with normal message processing', async () => {
    // Send a message
    await queue.sendMessage({
      queue_name: 'test-lease-sweep',
      message_body: 'test message',
    });

    // Receive it
    const result1 = await queue.receiveMessage({
      queue_name: 'test-lease-sweep',
      max_number_of_messages: 1,
    });

    expect(result1.messages).toHaveLength(1);

    // Delete it immediately (before expiry)
    await queue.deleteMessage({
      queue_name: 'test-lease-sweep',
      receipt_handle: result1.messages[0].receipt_handle,
    });

    // Wait for sweep to run
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Should be no messages (deleted, not recovered)
    const bq = batchedQueue as any;
    expect(bq.inflightCount()).toBe(0);
    expect(bq.pendingCount()).toBe(0);
  });

  it('should stop sweep on shutdown', async () => {
    // Send a message
    await queue.sendMessage({
      queue_name: 'test-lease-sweep',
      message_body: 'test message',
    });

    // Receive it
    await queue.receiveMessage({
      queue_name: 'test-lease-sweep',
      max_number_of_messages: 1,
    });

    // Shutdown the queue
    await queue.shutdown();

    // Wait
    await new Promise((resolve) => setTimeout(resolve, 2500));

    // Sweep should NOT have run (queue is shut down)
    // Message should still be in-flight (because no sweep ran after shutdown)
    const bq = batchedQueue as any;
    expect(bq.inflightCount()).toBe(1);
  });
});

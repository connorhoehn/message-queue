import { jest } from '@jest/globals';
import { QueueInstance } from '../QueueInstance.js';
import { RetentionSweeper } from '../RetentionSweeper.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';
import type { QueueService } from '../QueueService.js';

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

  it('should remove messages older than retention period via sweeper', async () => {
    jest.useFakeTimers();
    try {
      // Pin system time so enqueuedAtMs is known
      const t0 = Date.now();
      jest.setSystemTime(t0);

      // Send 3 messages — enqueuedAtMs = t0
      await queue.sendMessage({ queue_name: 'test-retention', message_body: 'message 1' });
      await queue.sendMessage({ queue_name: 'test-retention', message_body: 'message 2' });
      await queue.sendMessage({ queue_name: 'test-retention', message_body: 'message 3' });

      // Verify all 3 are in queue
      const bq = batchedQueue as any;
      expect(bq.pending.length).toBe(3);

      // Wire a RetentionSweeper with a 60 s interval via a minimal QueueService stub
      const queueService: QueueService = {
        listQueues: () => ['test-retention'],
        getQueue: (name: string) => (name === 'test-retention' ? queue : null),
      } as unknown as QueueService;
      const sweeper = new RetentionSweeper(queueService, 60);

      // Advance time past retention period (3 s) so messages are stale
      jest.setSystemTime(t0 + 4_000);

      // Start sweeper — fires sweep() immediately (async, fire-and-forget)
      sweeper.start();
      // Flush microtasks so the initial sweep() promise resolves
      await Promise.resolve();
      await Promise.resolve();

      // All messages should be removed by the initial sweep
      expect(bq.pending.length).toBe(0);

      sweeper.stop();
    } finally {
      jest.useRealTimers();
    }
  });

  it('should remove only expired messages, keep fresh ones', async () => {
    jest.useFakeTimers();
    try {
      const t0 = Date.now();
      jest.setSystemTime(t0);

      // Send an "old" message at t0
      await queue.sendMessage({ queue_name: 'test-retention', message_body: 'old message' });

      // Advance time past the retention period for the first message
      jest.setSystemTime(t0 + 4_000);

      // Send a "fresh" message — enqueuedAtMs = t0 + 4_000
      await queue.sendMessage({ queue_name: 'test-retention', message_body: 'fresh message' });

      const bq = batchedQueue as any;
      expect(bq.pending.length).toBe(2);

      // Wire sweeper and fire initial sweep (system time already past old msg's deadline)
      const queueService: QueueService = {
        listQueues: () => ['test-retention'],
        getQueue: (name: string) => (name === 'test-retention' ? queue : null),
      } as unknown as QueueService;
      const sweeper = new RetentionSweeper(queueService, 60);
      sweeper.start();
      await Promise.resolve();
      await Promise.resolve();

      // Old message removed, fresh message kept
      expect(bq.pending.length).toBe(1);
      expect(bq.pending[0].body.body).toBe('fresh message');

      sweeper.stop();
    } finally {
      jest.useRealTimers();
    }
  });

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

  it('should stop sweeper on shutdown so expired messages are not removed', async () => {
    jest.useFakeTimers();
    try {
      const t0 = Date.now();
      jest.setSystemTime(t0);

      await queue.sendMessage({ queue_name: 'test-retention', message_body: 'test message' });

      // Wire sweeper but do NOT start it yet; shut down the queue first
      const queueService: QueueService = {
        listQueues: () => ['test-retention'],
        getQueue: (name: string) => (name === 'test-retention' ? queue : null),
      } as unknown as QueueService;
      const sweeper = new RetentionSweeper(queueService, 60);
      sweeper.start();
      await Promise.resolve();
      await Promise.resolve();

      // Message is not yet expired at t0, so initial sweep keeps it
      const bq = batchedQueue as any;
      expect(bq.pending.length).toBe(1);

      // Shut down the queue and stop the sweeper
      sweeper.stop();
      await queue.shutdown();

      // Advance time past retention period — sweeper is stopped so no sweep fires
      jest.setSystemTime(t0 + 65_000);
      jest.advanceTimersByTime(65_000);
      await Promise.resolve();
      await Promise.resolve();

      // Message should NOT be removed since sweeper is stopped
      expect(bq.pending.length).toBe(1);
    } finally {
      jest.useRealTimers();
    }
  });
});

import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';
import { metricsCollector } from '../../api/metrics.js';

describe('DelayedSweeper error handling', () => {
  let queue: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  let config: QueueConfiguration;

  beforeEach(() => {
    config = {
      queue_name: 'test-delayed-error',
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      fifo_queue: false,
      content_based_deduplication: false,
    };
    batchedQueue = new InMemoryBatchedQueue();
    // Inject the real metrics collector so the test can assert against
    // its in-memory counters. After the MetricsPort port (hub#1317) the
    // default port is a Noop unless server/index.ts wires it, so without
    // explicit injection these assertions would see zero bumps.
    queue = new QueueInstance(config, batchedQueue, undefined, undefined, metricsCollector);
  });

  afterEach(async () => {
    await queue.shutdown();
  });

  it('should retry delayed message promotion on enqueueBatch failure', async () => {
    const initialPromotedCount = metricsCollector.getMetrics().delayedMessagesPromoted;
    const initialErrorCount = metricsCollector.getMetrics().delayedSweeperErrors;

    // Send a delayed message
    await queue.sendMessage({
      queue_name: 'test-delayed-error',
      message_body: 'test delayed message',
      delay_seconds: 1,
    });

    // Verify message is in delayed queue
    expect(queue.getDelayedQueueDepth()).toBe(1);

    // Mock enqueueBatch to fail once
    let callCount = 0;
    const originalEnqueueBatch = batchedQueue.enqueueBatch.bind(batchedQueue);
    batchedQueue.enqueueBatch = async (envelopes: any[]) => {
      callCount++;
      if (callCount === 1) {
        throw new Error('Simulated enqueueBatch failure');
      }
      return originalEnqueueBatch(envelopes);
    };

    // Wait for first sweep attempt (should fail and re-queue)
    await new Promise((resolve) => setTimeout(resolve, 1500));

    // Error metric should have incremented
    expect(metricsCollector.getMetrics().delayedSweeperErrors).toBeGreaterThan(initialErrorCount);

    // Message should still be in delayed queue (re-added after failure)
    expect(queue.getDelayedQueueDepth()).toBe(1);

    // Wait for second sweep attempt (should succeed)
    await new Promise((resolve) => setTimeout(resolve, 1500));

    // Promotion metric should have incremented
    expect(metricsCollector.getMetrics().delayedMessagesPromoted).toBeGreaterThan(
      initialPromotedCount
    );

    // Message should now be in main queue
    const bq = batchedQueue as any;
    expect(bq.pendingCount()).toBe(1);

    // Delayed queue should be empty
    expect(queue.getDelayedQueueDepth()).toBe(0);
  });

  it('should track delayed queue depth in queue attributes', async () => {
    await queue.sendMessage({
      queue_name: 'test-delayed-error',
      message_body: 'delayed message 1',
      delay_seconds: 10,
    });

    await queue.sendMessage({
      queue_name: 'test-delayed-error',
      message_body: 'delayed message 2',
      delay_seconds: 20,
    });

    const attrs = await queue.getQueueAttributes({ queue_name: 'test-delayed-error' });

    expect(attrs.attributes.ApproximateNumberOfMessagesDelayed).toBe('2');
  });

  it('should increment promotion metric on successful delayed message promotion', async () => {
    const initialCount = metricsCollector.getMetrics().delayedMessagesPromoted;

    await queue.sendMessage({
      queue_name: 'test-delayed-error',
      message_body: 'test delayed',
      delay_seconds: 1,
    });

    // Wait for promotion
    await new Promise((resolve) => setTimeout(resolve, 1500));

    expect(metricsCollector.getMetrics().delayedMessagesPromoted).toBeGreaterThan(initialCount);
  });
});

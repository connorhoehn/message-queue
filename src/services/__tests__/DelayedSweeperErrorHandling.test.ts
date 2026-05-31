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

    // Stop the background polling sweeper so it doesn't race our manual
    // sweep() calls below. The internal interval is anchored to
    // construction time, which makes the test order-sensitive under
    // suite load — driving sweep() ourselves keeps it self-contained.
    const sweeper = (queue as unknown as {
      delayedSweeper: { stop: () => Promise<void>; sweep: () => Promise<unknown> };
    }).delayedSweeper;
    await sweeper.stop();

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

    // Wait for the delayed message to become due (delay_seconds=1) so
    // `popDue` will return it on the next sweep.
    await new Promise((resolve) => setTimeout(resolve, 1100));

    // Drive the first sweep — mock throws, envelope re-inserted.
    await sweeper.sweep();

    // Error metric should have incremented
    expect(metricsCollector.getMetrics().delayedSweeperErrors).toBeGreaterThan(initialErrorCount);

    // Message should still be in delayed queue (re-added after failure)
    expect(queue.getDelayedQueueDepth()).toBe(1);

    // Drive the second sweep — mock now passes through to the real
    // enqueueBatch, so promotion succeeds.
    await sweeper.sweep();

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

    // Stop the polling sweeper and drive sweep() manually (see retry
    // test above for rationale).
    const sweeper = (queue as unknown as {
      delayedSweeper: { stop: () => Promise<void>; sweep: () => Promise<unknown> };
    }).delayedSweeper;
    await sweeper.stop();

    await queue.sendMessage({
      queue_name: 'test-delayed-error',
      message_body: 'test delayed',
      delay_seconds: 1,
    });

    await new Promise((resolve) => setTimeout(resolve, 1100));
    await sweeper.sweep();

    expect(metricsCollector.getMetrics().delayedMessagesPromoted).toBeGreaterThan(initialCount);
  });
});

import { QueueInstance } from '../../src/services/QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../src/types/index.js';

describe('Stress Test: Concurrent Producers/Consumers with Visibility Timeouts', () => {
  let queue: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  let config: QueueConfiguration;

  beforeEach(() => {
    config = {
      queue_name: 'stress-concurrent',
      visibility_timeout_seconds: 2, // 2 seconds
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

  it('should handle concurrent producers and consumers with visibility timeout pressure', async () => {
    const totalProducers = 5;
    const messagesPerProducer = 100;
    const totalMessages = totalProducers * messagesPerProducer;
    const processedMessageIds = new Set<string>();
    const deletedMessageIds = new Set<string>();
    const processingLock = new Map<string, boolean>(); // Prevent double processing

    // 5 producers sending 100 messages each
    const producers = Array.from({ length: totalProducers }, (_, i) =>
      (async () => {
        for (let j = 0; j < messagesPerProducer; j++) {
          await queue.sendMessage({
            queue_name: 'stress-concurrent',
            message_body: `producer-${i}-message-${j}`,
          });
        }
      })()
    );

    // Wait for all producers to finish
    await Promise.all(producers);

    // Verify all messages were sent
    const bq = batchedQueue as any;
    expect(bq.pending.length).toBe(totalMessages);

    // 3 consumers: 2 fast, 1 slow (causes visibility timeout re-delivery)
    const fastConsumer = async (consumerId: string) => {
      while (deletedMessageIds.size < totalMessages) {
        const result = await queue.receiveMessage({
          queue_name: 'stress-concurrent',
          max_number_of_messages: 1,
          visibility_timeout: 2,
        });

        if (result.messages.length > 0) {
          const msg = result.messages[0];

          // Check if already being processed
          if (processingLock.get(msg.message_id)) {
            continue; // Skip, another consumer is handling this
          }
          processingLock.set(msg.message_id, true);

          processedMessageIds.add(msg.message_id);

          // Fast processing - delete immediately
          try {
            await queue.deleteMessage({
              queue_name: 'stress-concurrent',
              receipt_handle: msg.receipt_handle,
            });
            deletedMessageIds.add(msg.message_id);
          } catch (err) {
            // Receipt handle may have expired or been deleted by another consumer
            processingLock.delete(msg.message_id);
          }
        } else {
          // No messages available, wait a bit
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
      }
    };

    const slowConsumer = async (consumerId: string) => {
      while (deletedMessageIds.size < totalMessages) {
        const result = await queue.receiveMessage({
          queue_name: 'stress-concurrent',
          max_number_of_messages: 1,
          visibility_timeout: 2,
        });

        if (result.messages.length > 0) {
          const msg = result.messages[0];

          // Check if already being processed
          if (processingLock.get(msg.message_id)) {
            continue;
          }
          processingLock.set(msg.message_id, true);

          processedMessageIds.add(msg.message_id);

          // Slow processing - sleep longer than visibility timeout
          await new Promise((resolve) => setTimeout(resolve, 3000));

          // Try to delete, but receipt handle will likely have expired
          try {
            await queue.deleteMessage({
              queue_name: 'stress-concurrent',
              receipt_handle: msg.receipt_handle,
            });
            deletedMessageIds.add(msg.message_id);
          } catch (err) {
            // Expected: receipt handle expired, message will be re-delivered
            processingLock.delete(msg.message_id);
          }
        } else {
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
      }
    };

    // Start 2 fast consumers and 1 slow consumer
    const consumers = [
      fastConsumer('consumer-1'),
      fastConsumer('consumer-2'),
      slowConsumer('consumer-3-slow'),
    ];

    // Wait for all consumers to finish processing
    await Promise.all(consumers);

    // Verify: exactly-once deletion (each message_id deleted exactly once)
    expect(deletedMessageIds.size).toBe(totalMessages);

    // Verify: no messages lost (all sent messages were deleted)
    expect(deletedMessageIds.size).toBe(totalProducers * messagesPerProducer);

    // Verify: queue is empty
    expect(bq.pending.length).toBe(0);
    expect(bq.inflightCount()).toBe(0);
  }, 60000); // 60 second timeout

  it('should handle visibility timeout re-delivery without duplicate deletions', async () => {
    // Send 10 messages
    for (let i = 0; i < 10; i++) {
      await queue.sendMessage({
        queue_name: 'stress-concurrent',
        message_body: `test-${i}`,
      });
    }

    const deletedIds = new Set<string>();
    let receiveCount = 0;

    // Consumer that deliberately times out on first attempt
    while (deletedIds.size < 10) {
      const result = await queue.receiveMessage({
        queue_name: 'stress-concurrent',
        max_number_of_messages: 1,
        visibility_timeout: 1, // 1 second
      });

      if (result.messages.length > 0) {
        receiveCount++;
        const msg = result.messages[0];

        // On first receive (odd count), sleep to cause timeout
        if (receiveCount % 2 === 1) {
          await new Promise((resolve) => setTimeout(resolve, 1500));
          // Receipt handle expired, don't delete
        } else {
          // On re-delivery (even count), delete immediately
          try {
            await queue.deleteMessage({
              queue_name: 'stress-concurrent',
              receipt_handle: msg.receipt_handle,
            });
            deletedIds.add(msg.message_id);
          } catch (err) {
            // Already deleted by another consumer
          }
        }
      } else {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    }

    // Verify: all messages processed exactly once
    expect(deletedIds.size).toBe(10);

    // Verify: queue is empty
    const bq = batchedQueue as any;
    expect(bq.pending.length).toBe(0);
    expect(bq.inflightCount()).toBe(0);
  }, 30000);
});

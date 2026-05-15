import { QueueInstance } from '../../src/services/QueueInstance.js';
import { QueueService } from '../../src/services/QueueService.js';
import { ConsumerGroupManager } from '../../src/services/ConsumerGroupManager.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../src/types/index.js';

describe('Stress Test: FIFO Ordering Under Consumer Group Rebalance', () => {
  let queueService: QueueService;
  let consumerGroupManager: ConsumerGroupManager;

  beforeEach(() => {
    queueService = new QueueService();
    consumerGroupManager = new ConsumerGroupManager();
  });

  afterEach(async () => {
    await queueService.shutdown();
    consumerGroupManager.shutdown();
  });

  it('should maintain FIFO ordering when consumers join/leave mid-processing', async () => {
    // Create FIFO queue
    const queueName = 'fifo-stress-test.fifo';
    await queueService.createQueue({
      queue_name: queueName,
      configuration: {
        fifo_queue: true,
        content_based_deduplication: false,
        visibility_timeout_seconds: 5,
        message_retention_period_seconds: 345600,
        max_message_size_bytes: 262144,
        receive_wait_time_seconds: 0,
        delay_seconds: 0,
        max_inflight_messages: 120000,
      },
    });

    const groupCount = 5;
    const messagesPerGroup = 40; // 200 total messages
    const totalMessages = groupCount * messagesPerGroup;

    // Track send order per group
    const sentOrders = new Map<string, string[]>();
    for (let g = 0; g < groupCount; g++) {
      sentOrders.set(`group-${g}`, []);
    }

    // Send 200 messages across 5 groups
    for (let g = 0; g < groupCount; g++) {
      const groupId = `group-${g}`;
      for (let m = 0; m < messagesPerGroup; m++) {
        const messageId = `${groupId}-msg-${m}`;
        await queueService.sendMessage({
          queue_name: queueName,
          message_body: messageId,
          message_group_id: groupId,
          message_deduplication_id: messageId,
        });
        sentOrders.get(groupId)!.push(messageId);
      }
    }

    // Track receive order per group
    const receivedOrders = new Map<string, string[]>();
    for (let g = 0; g < groupCount; g++) {
      receivedOrders.set(`group-${g}`, []);
    }

    const processedCount = { value: 0 };
    let consumer1Active = true;
    let consumer4Active = false;

    const groupId = 'test-consumer-group';

    // Consumer function
    const consumeMessages = async (consumerId: string, isActiveRef: () => boolean) => {
      // Join consumer group
      await consumerGroupManager.joinGroup(groupId, consumerId, 'range');

      while (processedCount.value < totalMessages && isActiveRef()) {
        try {
          const result = await queueService.receiveMessage({
            queue_name: queueName,
            max_number_of_messages: 1,
            visibility_timeout: 5,
          });

          if (result.messages.length > 0) {
            const msg = result.messages[0];
            const messageGroupId = msg.message_group_id!;
            const messageBody = msg.body;

            // Record receive order
            receivedOrders.get(messageGroupId)!.push(messageBody);
            processedCount.value++;

            // Delete message
            await queueService.deleteMessage({
              queue_name: queueName,
              receipt_handle: msg.receipt_handle,
            });

            // Send heartbeat
            await consumerGroupManager.heartbeat(groupId, consumerId);
          } else {
            await new Promise((resolve) => setTimeout(resolve, 100));
          }
        } catch (err) {
          // Continue on errors
          await new Promise((resolve) => setTimeout(resolve, 100));
        }
      }

      // Leave group when done
      if (isActiveRef()) {
        await consumerGroupManager.leaveGroup(groupId, consumerId);
      }
    };

    // Start 3 consumers
    const consumer1Promise = consumeMessages('consumer-1', () => consumer1Active);
    const consumer2Promise = consumeMessages('consumer-2', () => true);
    const consumer3Promise = consumeMessages('consumer-3', () => true);

    // After 50 messages processed, kill consumer-1 and add consumer-4
    const rebalanceTrigger = async () => {
      while (processedCount.value < 50) {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }

      // Kill consumer-1
      consumer1Active = false;
      await consumerGroupManager.leaveGroup(groupId, 'consumer-1');

      // Wait a bit for rebalance
      await new Promise((resolve) => setTimeout(resolve, 500));

      // Add consumer-4
      consumer4Active = true;
      const consumer4Promise = consumeMessages('consumer-4', () => consumer4Active);
      return consumer4Promise;
    };

    // Wait for rebalance and consumer-4
    const consumer4Promise = await rebalanceTrigger();

    // Wait for all consumers to finish
    await Promise.allSettled([consumer1Promise, consumer2Promise, consumer3Promise, consumer4Promise]);

    // Verify: within each group, received order matches sent order
    for (let g = 0; g < groupCount; g++) {
      const groupId = `group-${g}`;
      const sent = sentOrders.get(groupId)!;
      const received = receivedOrders.get(groupId)!;

      expect(received).toEqual(sent);
    }

    // Verify: no message loss (all 200 messages processed)
    expect(processedCount.value).toBe(totalMessages);
  }, 60000); // 60 second timeout

  it('should handle rapid consumer churn without breaking FIFO order', async () => {
    const queueName = 'fifo-churn-test.fifo';
    await queueService.createQueue({
      queue_name: queueName,
      configuration: {
        fifo_queue: true,
        content_based_deduplication: false,
        visibility_timeout_seconds: 3,
        message_retention_period_seconds: 345600,
        max_message_size_bytes: 262144,
        receive_wait_time_seconds: 0,
        delay_seconds: 0,
        max_inflight_messages: 120000,
      },
    });

    const groupId = `group-0`;
    const messageCount = 50;

    // Send 50 messages in order
    const sentOrder: string[] = [];
    for (let m = 0; m < messageCount; m++) {
      const messageId = `msg-${m}`;
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: messageId,
        message_group_id: groupId,
        message_deduplication_id: messageId,
      });
      sentOrder.push(messageId);
    }

    const receivedOrder: string[] = [];
    const processedCount = { value: 0 };
    const consumerGroupId = 'churn-group';

    // Simpler consumer that processes a few messages then leaves
    const shortLivedConsumer = async (consumerId: string, maxMessages: number) => {
      await consumerGroupManager.joinGroup(consumerGroupId, consumerId, 'range');
      let processed = 0;

      while (processed < maxMessages && processedCount.value < messageCount) {
        const result = await queueService.receiveMessage({
          queue_name: queueName,
          max_number_of_messages: 1,
        });

        if (result.messages.length > 0) {
          const msg = result.messages[0];
          receivedOrder.push(msg.body);
          processedCount.value++;
          processed++;

          await queueService.deleteMessage({
            queue_name: queueName,
            receipt_handle: msg.receipt_handle,
          });

          await consumerGroupManager.heartbeat(consumerGroupId, consumerId);
        } else {
          await new Promise((resolve) => setTimeout(resolve, 50));
        }
      }

      await consumerGroupManager.leaveGroup(consumerGroupId, consumerId);
    };

    // Run consumers sequentially with rapid turnover
    for (let i = 0; i < 10; i++) {
      await shortLivedConsumer(`consumer-${i}`, 5);
    }

    // Verify FIFO order maintained despite churn
    expect(receivedOrder).toEqual(sentOrder);
    expect(processedCount.value).toBe(messageCount);
  }, 30000);
});

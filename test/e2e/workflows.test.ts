// End-to-end tests for major queue workflows

import { QueueService } from '../../src/services/QueueService.js';

describe('E2E Workflow Tests', () => {
  let queueService: QueueService;

  beforeEach(() => {
    queueService = new QueueService();
  });

  describe('Multi-queue workflow', () => {
    it('should handle multiple queues independently', async () => {
      // Create multiple queues
      const queues = ['orders', 'notifications', 'analytics'];
      for (const queueName of queues) {
        await queueService.createQueue({ queue_name: queueName });
      }

      // Send messages to each queue
      await queueService.sendMessage({
        queue_name: 'orders',
        message_body: JSON.stringify({ orderId: 123, amount: 99.99 }),
      });

      await queueService.sendMessage({
        queue_name: 'notifications',
        message_body: JSON.stringify({ userId: 456, type: 'email' }),
      });

      await queueService.sendMessage({
        queue_name: 'analytics',
        message_body: JSON.stringify({ event: 'page_view', url: '/home' }),
      });

      // Receive from each queue independently
      const ordersMsg = await queueService.receiveMessage({
        queue_name: 'orders',
        max_messages: 1,
      });
      expect(ordersMsg.messages).toHaveLength(1);
      expect(JSON.parse(ordersMsg.messages![0].body).orderId).toBe(123);

      const notifMsg = await queueService.receiveMessage({
        queue_name: 'notifications',
        max_messages: 1,
      });
      expect(notifMsg.messages).toHaveLength(1);
      expect(JSON.parse(notifMsg.messages![0].body).userId).toBe(456);

      const analyticsMsg = await queueService.receiveMessage({
        queue_name: 'analytics',
        max_messages: 1,
      });
      expect(analyticsMsg.messages).toHaveLength(1);
      expect(JSON.parse(analyticsMsg.messages![0].event)).toBe('page_view');

      // Cleanup
      for (const queueName of queues) {
        await queueService.deleteQueue({ queue_name: queueName });
      }
    });
  });

  describe('Consumer group failover', () => {
    it('should reassign partitions when consumer leaves', async () => {
      const queueName = 'failover-test-queue';
      await queueService.createQueue({ queue_name: queueName });

      // Consumer 1 joins
      const consumer1 = await queueService.joinConsumerGroup({
        queue_name: queueName,
        group_id: 'test-group',
        consumer_id: 'consumer-1',
        strategy: 'range',
      });

      expect(consumer1.assignments).toBeDefined();
      const consumer1Partitions = consumer1.assignments.length;

      // Consumer 2 joins (should trigger rebalance)
      const consumer2 = await queueService.joinConsumerGroup({
        queue_name: queueName,
        group_id: 'test-group',
        consumer_id: 'consumer-2',
        strategy: 'range',
      });

      expect(consumer2.assignments).toBeDefined();

      // Verify both have assignments
      expect(consumer1Partitions).toBeGreaterThan(0);
      expect(consumer2.assignments.length).toBeGreaterThan(0);

      // Consumer 1 leaves
      await queueService.leaveConsumerGroup({
        queue_name: queueName,
        group_id: 'test-group',
        consumer_id: 'consumer-1',
      });

      // Consumer 3 joins (should get consumer 1's old assignments)
      const consumer3 = await queueService.joinConsumerGroup({
        queue_name: queueName,
        group_id: 'test-group',
        consumer_id: 'consumer-3',
        strategy: 'range',
      });

      expect(consumer3.assignments).toBeDefined();
      expect(consumer3.assignments.length).toBeGreaterThan(0);

      // Cleanup
      await queueService.leaveConsumerGroup({
        queue_name: queueName,
        group_id: 'test-group',
        consumer_id: 'consumer-2',
      });
      await queueService.leaveConsumerGroup({
        queue_name: queueName,
        group_id: 'test-group',
        consumer_id: 'consumer-3',
      });
      await queueService.deleteQueue({ queue_name: queueName });
    });
  });

  describe('DLQ routing, redrive, and replay', () => {
    it('should route failed messages to DLQ and support redrive', async () => {
      const mainQueue = 'main-dlq-queue';
      const dlqName = 'main-dlq-queue-dlq';

      // Create main queue with DLQ configuration
      await queueService.createQueue({
        queue_name: mainQueue,
        configuration: {
          dead_letter_target_arn: `arn:message-queue:queue:${dlqName}`,
          max_receive_count: 3,
        },
      });

      // Create DLQ
      await queueService.createQueue({ queue_name: dlqName });

      // Send a message
      const sendResponse = await queueService.sendMessage({
        queue_name: mainQueue,
        message_body: 'Test DLQ message',
      });

      // Receive and nack 3 times to trigger DLQ routing
      for (let i = 0; i < 3; i++) {
        const receiveResponse = await queueService.receiveMessage({
          queue_name: mainQueue,
          max_messages: 1,
          visibility_timeout_seconds: 1,
        });

        expect(receiveResponse.messages).toHaveLength(1);
        expect(receiveResponse.messages![0].message_id).toBe(sendResponse.message_id);

        // Let visibility timeout expire (simulates nack)
        await new Promise((resolve) => setTimeout(resolve, 1100));
      }

      // Message should now be in DLQ
      const dlqReceive = await queueService.receiveMessage({
        queue_name: dlqName,
        max_messages: 1,
      });

      expect(dlqReceive.messages).toHaveLength(1);
      expect(dlqReceive.messages![0].message_id).toBe(sendResponse.message_id);

      // Redrive message back to main queue
      const redriveResponse = await queueService.redriveMessages({
        source_queue_name: dlqName,
        target_queue_name: mainQueue,
        max_messages: 1,
      });

      expect(redriveResponse.messages_moved).toBe(1);

      // Verify message is back in main queue
      const mainReceive = await queueService.receiveMessage({
        queue_name: mainQueue,
        max_messages: 1,
      });

      expect(mainReceive.messages).toHaveLength(1);
      expect(mainReceive.messages![0].body).toBe('Test DLQ message');

      // Cleanup
      if (mainReceive.messages![0].receipt_handle) {
        await queueService.deleteMessage({
          queue_name: mainQueue,
          receipt_handle: mainReceive.messages![0].receipt_handle,
        });
      }

      await queueService.deleteQueue({ queue_name: mainQueue });
      await queueService.deleteQueue({ queue_name: dlqName });
    }, 10000);
  });

  describe('Concurrent producers and consumers', () => {
    it('should handle concurrent operations correctly', async () => {
      const queueName = 'concurrent-queue';
      await queueService.createQueue({ queue_name: queueName });

      const producerCount = 3;
      const consumerCount = 2;
      const messagesPerProducer = 20;
      const totalMessages = producerCount * messagesPerProducer;

      // Start concurrent producers
      const producers = Array.from({ length: producerCount }, async (_, i) => {
        const messages = [];
        for (let j = 0; j < messagesPerProducer; j++) {
          const response = await queueService.sendMessage({
            queue_name: queueName,
            message_body: `Producer ${i} - Message ${j}`,
          });
          messages.push(response.message_id);
        }
        return messages;
      });

      const producedIds = (await Promise.all(producers)).flat();
      expect(producedIds).toHaveLength(totalMessages);

      // Start concurrent consumers
      const consumedMessages: string[] = [];
      const consumers = Array.from({ length: consumerCount }, async () => {
        const received: string[] = [];
        while (consumedMessages.length < totalMessages) {
          const response = await queueService.receiveMessage({
            queue_name: queueName,
            max_messages: 5,
            visibility_timeout_seconds: 10,
          });

          if (response.messages && response.messages.length > 0) {
            for (const message of response.messages) {
              received.push(message.message_id);
              consumedMessages.push(message.message_id);

              if (message.receipt_handle) {
                await queueService.deleteMessage({
                  queue_name: queueName,
                  receipt_handle: message.receipt_handle,
                });
              }
            }
          } else {
            await new Promise((resolve) => setTimeout(resolve, 10));
          }

          if (consumedMessages.length >= totalMessages) break;
        }
        return received;
      });

      await Promise.all(consumers);

      // Verify all messages were consumed exactly once
      expect(consumedMessages).toHaveLength(totalMessages);
      const uniqueConsumed = new Set(consumedMessages);
      expect(uniqueConsumed.size).toBe(totalMessages);

      // Cleanup
      await queueService.deleteQueue({ queue_name: queueName });
    }, 30000);
  });

  describe('FIFO queue workflow', () => {
    it('should maintain message order within message groups', async () => {
      const queueName = 'test-fifo.fifo';
      await queueService.createQueue({
        queue_name: queueName,
        configuration: {
          fifo_queue: true,
        },
      });

      const groupId = 'order-123';
      const messageCount = 10;

      // Send ordered messages in a group
      const sentSequences: string[] = [];
      for (let i = 0; i < messageCount; i++) {
        const response = await queueService.sendMessage({
          queue_name: queueName,
          message_body: `Order step ${i}`,
          message_group_id: groupId,
          message_deduplication_id: `dedup-${i}`,
        });
        sentSequences.push(response.sequence_number!);
      }

      // Receive messages and verify order
      const receivedSequences: string[] = [];
      let messagesReceived = 0;

      while (messagesReceived < messageCount) {
        const response = await queueService.receiveMessage({
          queue_name: queueName,
          max_messages: 5,
        });

        if (response.messages && response.messages.length > 0) {
          for (const message of response.messages) {
            receivedSequences.push(message.sequence_number!);
            messagesReceived++;

            if (message.receipt_handle) {
              await queueService.deleteMessage({
                queue_name: queueName,
                receipt_handle: message.receipt_handle,
              });
            }
          }
        }
      }

      // Verify sequences match (FIFO order maintained)
      expect(receivedSequences).toEqual(sentSequences);

      // Cleanup
      await queueService.deleteQueue({ queue_name: queueName });
    });

    it('should deduplicate messages within 5-minute window', async () => {
      const queueName = 'dedup-test.fifo';
      await queueService.createQueue({
        queue_name: queueName,
        configuration: {
          fifo_queue: true,
          content_based_deduplication: false,
        },
      });

      const dedupId = 'unique-dedup-id';
      const groupId = 'test-group';

      // Send same message twice with same dedup ID
      const response1 = await queueService.sendMessage({
        queue_name: queueName,
        message_body: 'Duplicate message',
        message_group_id: groupId,
        message_deduplication_id: dedupId,
      });

      const response2 = await queueService.sendMessage({
        queue_name: queueName,
        message_body: 'Duplicate message',
        message_group_id: groupId,
        message_deduplication_id: dedupId,
      });

      // Second send should return same message ID (deduplicated)
      expect(response2.message_id).toBe(response1.message_id);

      // Should only receive one message
      const receiveResponse = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 10,
      });

      expect(receiveResponse.messages).toHaveLength(1);
      expect(receiveResponse.messages![0].message_id).toBe(response1.message_id);

      // Cleanup
      if (receiveResponse.messages![0].receipt_handle) {
        await queueService.deleteMessage({
          queue_name: queueName,
          receipt_handle: receiveResponse.messages![0].receipt_handle,
        });
      }
      await queueService.deleteQueue({ queue_name: queueName });
    });
  });

  describe('Delay queue workflow', () => {
    it('should respect per-queue and per-message delays', async () => {
      const queueName = 'delay-queue';
      await queueService.createQueue({
        queue_name: queueName,
        configuration: {
          delay_seconds: 2, // Default 2 second delay
        },
      });

      const startTime = Date.now();

      // Send message with default delay
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: 'Default delay message',
      });

      // Send message with custom 1 second delay (overrides queue default)
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: 'Custom delay message',
        delay_seconds: 1,
      });

      // Try to receive immediately - should get nothing
      const immediateReceive = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 10,
      });
      expect(immediateReceive.messages).toHaveLength(0);

      // Wait for custom delay to expire (1 second)
      await new Promise((resolve) => setTimeout(resolve, 1100));

      const afterCustomDelay = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 10,
      });

      // Should receive custom delay message
      expect(afterCustomDelay.messages).toHaveLength(1);
      expect(afterCustomDelay.messages![0].body).toBe('Custom delay message');

      // Wait for default delay to expire (2 seconds total)
      await new Promise((resolve) => setTimeout(resolve, 1000));

      const afterDefaultDelay = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 10,
      });

      // Should receive default delay message
      expect(afterDefaultDelay.messages).toHaveLength(1);
      expect(afterDefaultDelay.messages![0].body).toBe('Default delay message');

      const totalTime = Date.now() - startTime;
      expect(totalTime).toBeGreaterThanOrEqual(2000); // At least 2 seconds elapsed

      // Cleanup
      await queueService.deleteQueue({ queue_name: queueName });
    }, 10000);
  });

  describe('Message attributes and metadata', () => {
    it('should preserve message attributes through send/receive cycle', async () => {
      const queueName = 'attributes-queue';
      await queueService.createQueue({ queue_name: queueName });

      const attributes = {
        priority: { DataType: 'Number', StringValue: '5' },
        category: { DataType: 'String', StringValue: 'urgent' },
        timestamp: { DataType: 'Number', StringValue: Date.now().toString() },
      };

      // Send with attributes
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: 'Message with attributes',
        message_attributes: attributes,
      });

      // Receive and verify attributes
      const response = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 1,
      });

      expect(response.messages).toHaveLength(1);
      const message = response.messages![0];

      expect(message.message_attributes).toBeDefined();
      expect(message.message_attributes?.priority?.StringValue).toBe('5');
      expect(message.message_attributes?.category?.StringValue).toBe('urgent');
      expect(message.message_attributes?.timestamp).toBeDefined();

      // Cleanup
      if (message.receipt_handle) {
        await queueService.deleteMessage({
          queue_name: queueName,
          receipt_handle: message.receipt_handle,
        });
      }
      await queueService.deleteQueue({ queue_name: queueName });
    });
  });

  describe('Visibility timeout workflow', () => {
    it('should allow message reprocessing after visibility timeout', async () => {
      const queueName = 'visibility-queue';
      await queueService.createQueue({ queue_name: queueName });

      // Send message
      const sendResponse = await queueService.sendMessage({
        queue_name: queueName,
        message_body: 'Visibility test message',
      });

      // Receive with short visibility timeout
      const receive1 = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 1,
        visibility_timeout_seconds: 2,
      });

      expect(receive1.messages).toHaveLength(1);
      expect(receive1.messages![0].message_id).toBe(sendResponse.message_id);

      // Try to receive immediately - should be empty (message invisible)
      const receive2 = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 1,
      });
      expect(receive2.messages).toHaveLength(0);

      // Wait for visibility timeout to expire
      await new Promise((resolve) => setTimeout(resolve, 2100));

      // Receive again - message should be visible
      const receive3 = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 1,
      });

      expect(receive3.messages).toHaveLength(1);
      expect(receive3.messages![0].message_id).toBe(sendResponse.message_id);

      // Cleanup
      if (receive3.messages![0].receipt_handle) {
        await queueService.deleteMessage({
          queue_name: queueName,
          receipt_handle: receive3.messages![0].receipt_handle,
        });
      }
      await queueService.deleteQueue({ queue_name: queueName });
    }, 10000);

    it('should extend visibility timeout with ChangeMessageVisibility', async () => {
      const queueName = 'extend-visibility-queue';
      await queueService.createQueue({ queue_name: queueName });

      // Send message
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: 'Extend visibility test',
      });

      // Receive with short visibility
      const receive1 = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 1,
        visibility_timeout_seconds: 2,
      });

      expect(receive1.messages).toHaveLength(1);
      const receiptHandle = receive1.messages![0].receipt_handle!;

      // Extend visibility timeout before it expires
      await new Promise((resolve) => setTimeout(resolve, 1000));
      await queueService.changeMessageVisibility({
        queue_name: queueName,
        receipt_handle: receiptHandle,
        visibility_timeout_seconds: 5,
      });

      // Wait original timeout period
      await new Promise((resolve) => setTimeout(resolve, 1500));

      // Message should still be invisible (extended timeout not expired)
      const receive2 = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 1,
      });
      expect(receive2.messages).toHaveLength(0);

      // Cleanup
      await queueService.deleteMessage({
        queue_name: queueName,
        receipt_handle: receiptHandle,
      });
      await queueService.deleteQueue({ queue_name: queueName });
    }, 10000);
  });
});

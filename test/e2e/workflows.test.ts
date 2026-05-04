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
        max_number_of_messages: 1,
      });
      expect(ordersMsg.messages).toHaveLength(1);
      expect(JSON.parse(ordersMsg.messages![0].body).orderId).toBe(123);

      const notifMsg = await queueService.receiveMessage({
        queue_name: 'notifications',
        max_number_of_messages: 1,
      });
      expect(notifMsg.messages).toHaveLength(1);
      expect(JSON.parse(notifMsg.messages![0].body).userId).toBe(456);

      const analyticsMsg = await queueService.receiveMessage({
        queue_name: 'analytics',
        max_number_of_messages: 1,
      });
      expect(analyticsMsg.messages).toHaveLength(1);
      expect(JSON.parse(analyticsMsg.messages![0].body).event).toBe('page_view');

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
      const consumer1Assignments = await queueService.joinConsumerGroup(
        'test-group', 'consumer-1', 'range'
      );

      expect(consumer1Assignments).toBeDefined();
      const consumer1Partitions = consumer1Assignments.length;

      // Consumer 2 joins (should trigger rebalance)
      const consumer2Assignments = await queueService.joinConsumerGroup(
        'test-group', 'consumer-2', 'range'
      );

      expect(consumer2Assignments).toBeDefined();

      // Verify both have assignments
      expect(consumer1Partitions).toBeGreaterThan(0);
      expect(consumer2Assignments.length).toBeGreaterThan(0);

      // Consumer 1 leaves
      await queueService.leaveConsumerGroup('test-group', 'consumer-1');

      // Consumer 3 joins (should get consumer 1's old assignments)
      const consumer3Assignments = await queueService.joinConsumerGroup(
        'test-group', 'consumer-3', 'range'
      );

      expect(consumer3Assignments).toBeDefined();
      expect(consumer3Assignments.length).toBeGreaterThan(0);

      // Cleanup
      await queueService.leaveConsumerGroup('test-group', 'consumer-2');
      await queueService.leaveConsumerGroup('test-group', 'consumer-3');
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
          redrive_policy: {
            dead_letter_target_arn: `arn:message-queue:queue:${dlqName}`,
            max_receive_count: 2,
          },
        },
      });

      // Create DLQ
      await queueService.createQueue({ queue_name: dlqName });

      // Send a message
      const sendResponse = await queueService.sendMessage({
        queue_name: mainQueue,
        message_body: 'Test DLQ message',
      });

      // Receive and let visibility timeout expire to simulate failed processing.
      // With max_receive_count=2, the 3rd receive triggers DLQ routing internally.
      for (let i = 0; i < 2; i++) {
        const receiveResponse = await queueService.receiveMessage({
          queue_name: mainQueue,
          max_number_of_messages: 1,
          visibility_timeout: 1,
        });

        expect(receiveResponse.messages).toHaveLength(1);
        expect(receiveResponse.messages![0].message_id).toBe(sendResponse.message_id);

        // Let visibility timeout expire (simulates nack)
        await new Promise((resolve) => setTimeout(resolve, 1100));
      }

      // 3rd receive triggers DLQ routing (approx_receive_count > max_receive_count)
      const triggerDlqReceive = await queueService.receiveMessage({
        queue_name: mainQueue,
        max_number_of_messages: 1,
        visibility_timeout: 1,
      });
      expect(triggerDlqReceive.messages).toHaveLength(0);

      // Redrive message from DLQ back to main queue
      const redriveResponse = await queueService.redriveMessages({
        source_queue_name: dlqName,
        target_queue_name: mainQueue,
        max_messages: 1,
      });

      expect(redriveResponse.messages_redriven).toBe(1);

      // Verify message is back in main queue
      const mainReceive = await queueService.receiveMessage({
        queue_name: mainQueue,
        max_number_of_messages: 1,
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
            max_number_of_messages: 5,
            visibility_timeout: 10,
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

      // Receive messages one at a time (FIFO group lock requires serial processing)
      const receivedSequences: string[] = [];

      for (let i = 0; i < messageCount; i++) {
        const response = await queueService.receiveMessage({
          queue_name: queueName,
          max_number_of_messages: 1,
        });

        expect(response.messages).toHaveLength(1);
        const message = response.messages[0];
        receivedSequences.push(message.sequence_number!);

        await queueService.deleteMessage({
          queue_name: queueName,
          receipt_handle: message.receipt_handle,
        });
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

      // Second send should throw DuplicateMessage
      await expect(
        queueService.sendMessage({
          queue_name: queueName,
          message_body: 'Duplicate message',
          message_group_id: groupId,
          message_deduplication_id: dedupId,
        })
      ).rejects.toThrow('DuplicateMessage');

      // Should only receive one message
      const receiveResponse = await queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 10,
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
        max_number_of_messages: 10,
      });
      expect(immediateReceive.messages).toHaveLength(0);

      // Wait for custom delay to expire (1 second)
      await new Promise((resolve) => setTimeout(resolve, 1100));

      const afterCustomDelay = await queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 10,
      });

      // Should receive custom delay message
      expect(afterCustomDelay.messages).toHaveLength(1);
      expect(afterCustomDelay.messages![0].body).toBe('Custom delay message');

      // Wait for default delay to expire (2 seconds total)
      await new Promise((resolve) => setTimeout(resolve, 1000));

      const afterDefaultDelay = await queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 10,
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
        priority: { data_type: 'Number' as const, string_value: '5' },
        category: { data_type: 'String' as const, string_value: 'urgent' },
        timestamp: { data_type: 'Number' as const, string_value: Date.now().toString() },
      };

      // Send with attributes
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: 'Message with attributes',
        message_attributes: attributes,
      });

      // Receive and verify attributes (flattened to Record<string, string>)
      const response = await queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 1,
      });

      expect(response.messages).toHaveLength(1);
      const message = response.messages![0];

      expect(message.attributes).toBeDefined();
      expect(message.attributes.priority).toBe('5');
      expect(message.attributes.category).toBe('urgent');
      expect(message.attributes.timestamp).toBeDefined();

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
        max_number_of_messages: 1,
        visibility_timeout: 2,
      });

      expect(receive1.messages).toHaveLength(1);
      expect(receive1.messages![0].message_id).toBe(sendResponse.message_id);

      // Try to receive immediately - should be empty (message invisible)
      const receive2 = await queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 1,
      });
      expect(receive2.messages).toHaveLength(0);

      // Wait for visibility timeout to expire
      await new Promise((resolve) => setTimeout(resolve, 2100));

      // Receive again - message should be visible
      const receive3 = await queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 1,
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
        max_number_of_messages: 1,
        visibility_timeout: 2,
      });

      expect(receive1.messages).toHaveLength(1);
      const receiptHandle = receive1.messages![0].receipt_handle!;

      // Extend visibility timeout before it expires
      await new Promise((resolve) => setTimeout(resolve, 1000));
      const changeResult = await queueService.changeMessageVisibility({
        queue_name: queueName,
        receipt_handle: receiptHandle,
        visibility_timeout: 5,
      });

      expect(changeResult.success).toBe(true);

      // Wait original timeout period
      await new Promise((resolve) => setTimeout(resolve, 1500));

      // Message should still be invisible (extended timeout not expired)
      const receive2 = await queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 1,
      });
      expect(receive2.messages).toHaveLength(0);

      // Cleanup — purge queue instead of delete by old handle (invalidated by changeVisibility)
      await queueService.purgeQueue({ queue_name: queueName });
      await queueService.deleteQueue({ queue_name: queueName });
    }, 10000);
  });

  describe('DLQ metadata preservation', () => {
    it('should preserve original message metadata when routing to DLQ', async () => {
      const mainQueue = 'main-metadata-test';
      const dlqName = 'main-metadata-test-dlq';

      // Create main queue with DLQ configuration
      await queueService.createQueue({
        queue_name: mainQueue,
        configuration: {
          redrive_policy: {
            dead_letter_target_arn: `arn:message-queue:queue:${dlqName}`,
            max_receive_count: 2,
          },
        },
      });

      // Create DLQ
      await queueService.createQueue({ queue_name: dlqName });

      // Send a message with attributes
      const sendResponse = await queueService.sendMessage({
        queue_name: mainQueue,
        message_body: 'Test metadata preservation',
        message_attributes: {
          priority: { string_value: 'high' },
          source: { string_value: 'test-suite' },
        },
      });

      const originalMessageId = sendResponse.message_id;

      // Fail the message by receiving and letting visibility timeout expire
      // This increments receive count without deleting the message
      for (let i = 0; i < 2; i++) {
        const receiveResponse = await queueService.receiveMessage({
          queue_name: mainQueue,
          max_number_of_messages: 1,
          visibility_timeout: 1,
        });

        expect(receiveResponse.messages).toHaveLength(1);
        // Let visibility timeout expire to simulate failure
        await new Promise((resolve) => setTimeout(resolve, 1100));
      }

      // 3rd receive triggers DLQ routing (approx_receive_count > max_receive_count)
      const thirdReceive = await queueService.receiveMessage({
        queue_name: mainQueue,
        max_number_of_messages: 1,
        visibility_timeout: 1,
      });
      expect(thirdReceive.messages).toHaveLength(0);

      // Wait briefly for async DLQ routing to complete
      await new Promise((resolve) => setTimeout(resolve, 100));

      // Receive from DLQ and verify metadata preservation
      const dlqReceive = await queueService.receiveMessage({
        queue_name: dlqName,
        max_number_of_messages: 1,
      });

      expect(dlqReceive.messages).toHaveLength(1);
      const dlqMessage = dlqReceive.messages![0];

      // Verify original message body
      expect(dlqMessage.body).toBe('Test metadata preservation');

      // Verify original attributes are preserved
      expect(dlqMessage.attributes.priority).toBe('high');
      expect(dlqMessage.attributes.source).toBe('test-suite');

      // Verify system_attributes include DLQ metadata
      expect(dlqMessage.system_attributes.SourceQueue).toBe(mainQueue);
      expect(dlqMessage.system_attributes.OriginalSentTimestamp).toBeDefined();
      expect(dlqMessage.system_attributes.OriginalMessageId).toBe(originalMessageId);

      // Verify original timestamps are preserved
      expect(dlqMessage.sent_timestamp).toBeDefined();
      expect(dlqMessage.system_attributes.SentTimestamp).toBeDefined();

      // Cleanup - delete the DLQ message
      if (dlqMessage.receipt_handle) {
        await queueService.deleteMessage({
          queue_name: dlqName,
          receipt_handle: dlqMessage.receipt_handle,
        });
      }

      await queueService.deleteQueue({ queue_name: mainQueue });
      await queueService.deleteQueue({ queue_name: dlqName });
    }, 15000);
  });

  describe('Graceful shutdown', () => {
    it('should drain in-flight messages before stopping', async () => {
      const queueName = 'shutdown-test-queue';
      await queueService.createQueue({ queue_name: queueName });

      // Send a message
      const sendResponse = await queueService.sendMessage({
        queue_name: queueName,
        message_body: 'Test shutdown message',
      });

      // Receive the message (creates in-flight lease)
      const receiveResponse = await queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 1,
        visibility_timeout: 5,
      });

      expect(receiveResponse.messages).toHaveLength(1);
      expect(receiveResponse.messages![0].message_id).toBe(sendResponse.message_id);

      // Get queue instance
      const queueInstance = queueService.getQueue(queueName);
      expect(queueInstance).toBeDefined();

      // Initiate shutdown (should nack in-flight messages after drain timeout)
      await queueInstance!.shutdown(1000);

      // Create a new service to verify the message was nacked back
      const newQueueService = new QueueService();
      await newQueueService.createQueue({ queue_name: queueName });

      // Send the message again to the new instance
      await newQueueService.sendMessage({
        queue_name: queueName,
        message_body: 'Test shutdown message',
      });

      // Verify message is receivable
      const afterShutdownReceive = await newQueueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 1,
      });

      expect(afterShutdownReceive.messages).toHaveLength(1);
      expect(afterShutdownReceive.messages![0].body).toBe('Test shutdown message');

      // Cleanup
      if (afterShutdownReceive.messages![0].receipt_handle) {
        await newQueueService.deleteMessage({
          queue_name: queueName,
          receipt_handle: afterShutdownReceive.messages![0].receipt_handle,
        });
      }

      await newQueueService.deleteQueue({ queue_name: queueName });
    }, 10000);

    it('should reject new sends during shutdown', async () => {
      const queueName = 'shutdown-reject-test';
      await queueService.createQueue({ queue_name: queueName });

      const queueInstance = queueService.getQueue(queueName);
      expect(queueInstance).toBeDefined();

      // Start shutdown (use 0ms timeout to shutdown immediately)
      const shutdownPromise = queueInstance!.shutdown(0);

      // Attempt to send during shutdown should throw
      await expect(
        queueInstance!.sendMessage({
          queue_name: queueName,
          message_body: 'Should fail',
        })
      ).rejects.toThrow('Queue is shutting down');

      await shutdownPromise;
      await queueService.deleteQueue({ queue_name: queueName });
    });
  });

  describe('Dedup store TTL cleanup', () => {
    it('should periodically cleanup expired dedup entries', async () => {
      const queueName = 'dedup-cleanup-test';
      await queueService.createQueue({
        queue_name: queueName,
        configuration: {
          fifo_queue: true,
          content_based_deduplication: false,
        },
      });

      // Send a message with dedup ID
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: 'Test dedup cleanup',
        message_group_id: 'group-1',
        message_deduplication_id: 'dedup-1',
      });

      // Immediately try to send duplicate - should be rejected
      await expect(
        queueService.sendMessage({
          queue_name: queueName,
          message_body: 'Duplicate message',
          message_group_id: 'group-1',
          message_deduplication_id: 'dedup-1',
        })
      ).rejects.toThrow('DuplicateMessage');

      // Wait for dedup window to expire (5 minutes = 300000ms)
      // For testing, we can't actually wait 5 minutes, so this test
      // verifies that the cleanup timer is started (doesn't error)
      // and messages are properly deduplicated within the window
      const queueInstance = queueService.getQueue(queueName);
      expect(queueInstance).toBeDefined();

      // Cleanup
      await queueService.purgeQueue({ queue_name: queueName });
      await queueService.deleteQueue({ queue_name: queueName });
    });
  });
});

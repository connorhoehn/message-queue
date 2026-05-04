// Property-based tests for FIFO queue invariants

import * as fc from 'fast-check';
import { QueueService } from '../../../src/services/QueueService.js';

describe('FIFO ordering invariants (property-based)', () => {
  // Helper to create a fresh queue for each property test iteration
  async function createFreshQueue(queueName: string): Promise<QueueService> {
    const qs = new QueueService();
    await qs.createQueue({
      queue_name: queueName,
      configuration: {
        fifo_queue: true,
        content_based_deduplication: false,
      },
    });
    return qs;
  }

  test('messages within a group are delivered in send order', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.string({ minLength: 1, maxLength: 20 }), // group ID
        fc.integer({ min: 2, max: 20 }), // message count
        async (groupId, messageCount) => {
          const queueName = `fifo-order-${Date.now()}-${Math.random()}.fifo`;
          const queueService = await createFreshQueue(queueName);

          // Send messages in sequence
          const sentMessages: string[] = [];
          for (let i = 0; i < messageCount; i++) {
            const body = `msg-${i}`;
            sentMessages.push(body);
            await queueService.sendMessage({
              queue_name: queueName,
              message_body: body,
              message_group_id: groupId,
              message_deduplication_id: `${groupId}-${i}`,
            });
          }

          // Receive all messages
          const receivedMessages: string[] = [];
          for (let i = 0; i < messageCount; i++) {
            const response = await queueService.receiveMessage({
              queue_name: queueName,
              max_number_of_messages: 1,
            });

            if (response.messages.length > 0) {
              receivedMessages.push(response.messages[0].body);
              await queueService.deleteMessage({
                queue_name: queueName,
                receipt_handle: response.messages[0].receipt_handle,
              });
            }
          }

          // Invariant: received order matches sent order
          expect(receivedMessages).toEqual(sentMessages);
        }
      ),
      { numRuns: 10 } // Reduced from default 100 for speed
    );
  });

  test('deduplication rejects duplicates within window', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.string({ minLength: 1, maxLength: 20 }), // group ID
        fc.string({ minLength: 1, maxLength: 30 }), // dedup ID
        fc.string({ minLength: 1, maxLength: 100 }), // message body
        async (groupId, dedupId, body) => {
          const queueName = `fifo-dedup-${Date.now()}-${Math.random()}.fifo`;
          const queueService = await createFreshQueue(queueName);

          // First send should succeed
          await queueService.sendMessage({
            queue_name: queueName,
            message_body: body,
            message_group_id: groupId,
            message_deduplication_id: dedupId,
          });

          // Second send with same dedup ID should fail (within 5-min window)
          await expect(
            queueService.sendMessage({
              queue_name: queueName,
              message_body: body,
              message_group_id: groupId,
              message_deduplication_id: dedupId,
            })
          ).rejects.toThrow('DuplicateMessage');

          // Clean up: receive and delete the message
          const response = await queueService.receiveMessage({
            queue_name: queueName,
            max_number_of_messages: 1,
          });
          if (response.messages.length > 0) {
            await queueService.deleteMessage({
              queue_name: queueName,
              receipt_handle: response.messages[0].receipt_handle,
            });
          }
        }
      ),
      { numRuns: 10 }
    );
  });

  test('messages from different groups can be received concurrently', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 2, max: 5 }), // number of groups
        fc.integer({ min: 2, max: 10 }), // messages per group
        async (groupCount, messagesPerGroup) => {
          const queueName = `fifo-parallel-${Date.now()}-${Math.random()}.fifo`;
          const queueService = await createFreshQueue(queueName);

          // Send messages across multiple groups
          const groups: string[] = [];
          for (let g = 0; g < groupCount; g++) {
            const groupId = `group-${g}`;
            groups.push(groupId);
            for (let m = 0; m < messagesPerGroup; m++) {
              await queueService.sendMessage({
                queue_name: queueName,
                message_body: `g${g}-m${m}`,
                message_group_id: groupId,
                message_deduplication_id: `${groupId}-${m}`,
              });
            }
          }

          // Receive messages up to max batch size
          const response = await queueService.receiveMessage({
            queue_name: queueName,
            max_number_of_messages: 10,
          });

          // Invariant: we should receive messages from at least 2 different groups
          // (proving cross-group parallelism)
          const receivedGroups = new Set(
            response.messages.map((m) => m.message_group_id)
          );

          expect(receivedGroups.size).toBeGreaterThanOrEqual(
            Math.min(2, groupCount)
          );

          // Clean up: delete all received messages
          for (const msg of response.messages) {
            await queueService.deleteMessage({
              queue_name: queueName,
              receipt_handle: msg.receipt_handle,
            });
          }
        }
      ),
      { numRuns: 10 }
    );
  });
});

describe('FIFO sequence number invariants', () => {
  async function createFreshQueue(queueName: string): Promise<QueueService> {
    const qs = new QueueService();
    await qs.createQueue({
      queue_name: queueName,
      configuration: {
        fifo_queue: true,
        content_based_deduplication: false,
      },
    });
    return qs;
  }

  test('sequence numbers are monotonically increasing within a queue', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 3, max: 15 }), // message count
        async (messageCount) => {
          const queueName = `fifo-seq-${Date.now()}-${Math.random()}.fifo`;
          const queueService = await createFreshQueue(queueName);
          const sequenceNumbers: number[] = [];

          // Send messages
          for (let i = 0; i < messageCount; i++) {
            const response = await queueService.sendMessage({
              queue_name: queueName,
              message_body: `message-${i}`,
              message_group_id: 'test-group',
              message_deduplication_id: `dedup-${i}`,
            });

            if (response.sequence_number) {
              sequenceNumbers.push(parseInt(response.sequence_number, 10));
            }
          }

          // Invariant: sequence numbers should be strictly increasing
          for (let i = 1; i < sequenceNumbers.length; i++) {
            expect(sequenceNumbers[i]).toBeGreaterThan(sequenceNumbers[i - 1]);
          }

          // Clean up
          for (let i = 0; i < messageCount; i++) {
            const response = await queueService.receiveMessage({
              queue_name: queueName,
              max_number_of_messages: 1,
            });
            if (response.messages.length > 0) {
              await queueService.deleteMessage({
                queue_name: queueName,
                receipt_handle: response.messages[0].receipt_handle,
              });
            }
          }
        }
      ),
      { numRuns: 10 }
    );
  });
});

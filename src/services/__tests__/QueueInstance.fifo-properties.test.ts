// Property-based tests for FIFO ordering invariants using fast-check

import { jest } from '@jest/globals';
import * as fc from 'fast-check';
import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';
import type { InternalMessage } from '../QueueInstance.js';

describe('QueueInstance FIFO property-based tests', () => {
  const createFifoQueue = (contentBasedDedup: boolean = false): QueueInstance => {
    const queueConfig: QueueConfiguration = {
      queue_name: 'fifo-property-test.fifo',
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 3600,
      max_message_size_bytes: 262144,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      fifo_queue: true,
      content_based_deduplication: contentBasedDedup,
    };

    const batchedQueue = new InMemoryBatchedQueue<InternalMessage>();
    return new QueueInstance(queueConfig, batchedQueue);
  };

  describe('message group ordering', () => {
    it('should preserve FIFO order within a single message group', async () => {
      await fc.assert(
        fc.asyncProperty(
          fc.array(fc.integer({ min: 0, max: 1000 }), { minLength: 5, maxLength: 20 }),
          async (messageNumbers) => {
            const queueInstance = createFifoQueue(false); // Disable content-based dedup
            const messageGroupId = 'test-group';
            const messageBodies = messageNumbers.map((n, idx) => `msg-${n}-${idx}`); // Ensure uniqueness

            // Send all messages in order
            for (let i = 0; i < messageBodies.length; i++) {
              await queueInstance.sendMessage({
                queue_name: 'fifo-property-test.fifo',
                message_body: messageBodies[i],
                message_group_id: messageGroupId,
                message_deduplication_id: `dedup-${i}`,
              });
            }

            // Receive all messages
            const receivedBodies: string[] = [];
            for (let i = 0; i < messageBodies.length; i++) {
              const response = await queueInstance.receiveMessage({
                queue_name: 'fifo-property-test.fifo',
                max_number_of_messages: 1,
              });

              if (response.messages.length > 0) {
                receivedBodies.push(response.messages[0].body);
                await queueInstance.deleteMessage({
                  queue_name: 'fifo-property-test.fifo',
                  receipt_handle: response.messages[0].receipt_handle!,
                });
              }
            }

            // Assert: received order matches sent order
            expect(receivedBodies).toEqual(messageBodies);
          }
        ),
        { numRuns: 20 }
      );
    });

    it('should maintain independent ordering for different message groups', async () => {
      await fc.assert(
        fc.asyncProperty(
          fc.tuple(
            fc.array(fc.integer({ min: 0, max: 1000 }), { minLength: 3, maxLength: 10 }),
            fc.array(fc.integer({ min: 0, max: 1000 }), { minLength: 3, maxLength: 10 })
          ),
          async ([group1Numbers, group2Numbers]) => {
            const queueInstance = createFifoQueue(false);
            const group1Bodies = group1Numbers.map((n, idx) => `g1-${n}-${idx}`);
            const group2Bodies = group2Numbers.map((n, idx) => `g2-${n}-${idx}`);

            // Send messages to group1
            for (let i = 0; i < group1Bodies.length; i++) {
              await queueInstance.sendMessage({
                queue_name: 'fifo-property-test.fifo',
                message_body: group1Bodies[i],
                message_group_id: 'group-1',
                message_deduplication_id: `g1-dedup-${i}`,
              });
            }

            // Send messages to group2
            for (let i = 0; i < group2Bodies.length; i++) {
              await queueInstance.sendMessage({
                queue_name: 'fifo-property-test.fifo',
                message_body: group2Bodies[i],
                message_group_id: 'group-2',
                message_deduplication_id: `g2-dedup-${i}`,
              });
            }

            // Receive all messages and separate by prefix
            const group1Received: string[] = [];
            const group2Received: string[] = [];
            const totalMessages = group1Bodies.length + group2Bodies.length;

            for (let i = 0; i < totalMessages; i++) {
              const response = await queueInstance.receiveMessage({
                queue_name: 'fifo-property-test.fifo',
                max_number_of_messages: 1,
              });

              if (response.messages.length > 0) {
                const msg = response.messages[0];
                if (msg.body.startsWith('g1-')) {
                  group1Received.push(msg.body);
                } else if (msg.body.startsWith('g2-')) {
                  group2Received.push(msg.body);
                }

                await queueInstance.deleteMessage({
                  queue_name: 'fifo-property-test.fifo',
                  receipt_handle: msg.receipt_handle!,
                });
              }
            }

            // Assert: each group maintains its own order (received may be subset if some still in-flight)
            // Verify that whatever we received from each group is in order
            for (let i = 0; i < group1Received.length; i++) {
              expect(group1Received[i]).toBe(group1Bodies[i]);
            }
            for (let i = 0; i < group2Received.length; i++) {
              expect(group2Received[i]).toBe(group2Bodies[i]);
            }

            // Verify we got all messages
            expect(group1Received.length + group2Received.length).toBe(totalMessages);
          }
        ),
        { numRuns: 15 }
      );
    });
  });

  describe('deduplication', () => {
    it('should reject duplicate deduplication IDs within dedup window', async () => {
      await fc.assert(
        fc.asyncProperty(
          fc.tuple(fc.uuid(), fc.uuid()),
          async ([messageBody, dedupId]) => {
            const queueInstance = createFifoQueue(false);

            // Send first message
            const response1 = await queueInstance.sendMessage({
              queue_name: 'fifo-property-test.fifo',
              message_body: messageBody,
              message_group_id: 'test-group',
              message_deduplication_id: dedupId,
            });

            expect(response1.message_id).toBeDefined();

            // Attempt to send duplicate (same dedup ID) - should throw
            await expect(
              queueInstance.sendMessage({
                queue_name: 'fifo-property-test.fifo',
                message_body: 'different body',
                message_group_id: 'test-group',
                message_deduplication_id: dedupId,
              })
            ).rejects.toThrow('DuplicateMessage');

            // Receive - should only get one message
            const receiveResponse = await queueInstance.receiveMessage({
              queue_name: 'fifo-property-test.fifo',
              max_number_of_messages: 10,
            });

            expect(receiveResponse.messages.length).toBe(1);
            expect(receiveResponse.messages[0].body).toBe(messageBody);

            // Clean up
            await queueInstance.deleteMessage({
              queue_name: 'fifo-property-test.fifo',
              receipt_handle: receiveResponse.messages[0].receipt_handle!,
            });
          }
        ),
        { numRuns: 20 }
      );
    });

    it('should use content-based deduplication when enabled', async () => {
      await fc.assert(
        fc.asyncProperty(
          fc.uuid(),
          async (messageBody) => {
            const queueInstance = createFifoQueue(true);

            // Send same body twice without explicit dedup ID
            const response1 = await queueInstance.sendMessage({
              queue_name: 'fifo-property-test.fifo',
              message_body: messageBody,
              message_group_id: 'test-group',
            });

            // Should throw DuplicateMessage on second send
            await expect(
              queueInstance.sendMessage({
                queue_name: 'fifo-property-test.fifo',
                message_body: messageBody,
                message_group_id: 'test-group',
              })
            ).rejects.toThrow('DuplicateMessage');

            // Receive - should only get one message
            const receiveResponse = await queueInstance.receiveMessage({
              queue_name: 'fifo-property-test.fifo',
              max_number_of_messages: 10,
            });

            expect(receiveResponse.messages.length).toBe(1);

            // Clean up
            await queueInstance.deleteMessage({
              queue_name: 'fifo-property-test.fifo',
              receipt_handle: receiveResponse.messages[0].receipt_handle!,
            });
          }
        ),
        { numRuns: 20 }
      );
    });

    it('should scope deduplication globally (not per-group)', async () => {
      await fc.assert(
        fc.asyncProperty(
          fc.tuple(fc.uuid(), fc.uuid()),
          async ([messageBody, dedupId]) => {
            const queueInstance = createFifoQueue(false);

            // Send to group-1 with dedupId
            await queueInstance.sendMessage({
              queue_name: 'fifo-property-test.fifo',
              message_body: messageBody,
              message_group_id: 'group-1',
              message_deduplication_id: dedupId,
            });

            // Send to group-2 with same dedupId - should fail (global dedup scope)
            await expect(
              queueInstance.sendMessage({
                queue_name: 'fifo-property-test.fifo',
                message_body: messageBody,
                message_group_id: 'group-2',
                message_deduplication_id: dedupId,
              })
            ).rejects.toThrow('DuplicateMessage');

            // Receive - should only get 1 message
            const receiveResponse = await queueInstance.receiveMessage({
              queue_name: 'fifo-property-test.fifo',
              max_number_of_messages: 10,
            });

            expect(receiveResponse.messages.length).toBe(1);

            // Clean up
            await queueInstance.deleteMessage({
              queue_name: 'fifo-property-test.fifo',
              receipt_handle: receiveResponse.messages[0].receipt_handle!,
            });
          }
        ),
        { numRuns: 15 }
      );
    });
  });

  describe('batch operations ordering', () => {
    it('should maintain FIFO order for batch send operations', async () => {
      await fc.assert(
        fc.asyncProperty(
          fc.array(fc.integer({ min: 0, max: 1000 }), { minLength: 10, maxLength: 50 }),
          async (messageNumbers) => {
            const queueInstance = createFifoQueue(false);
            const messageGroupId = 'batch-group';
            const messageBodies = messageNumbers.map((n, idx) => `batch-${n}-${idx}`);

            // Send all messages in a single batch
            const entries = messageBodies.map((body, idx) => ({
              id: `msg-${idx}`,
              message_body: body,
              message_group_id: messageGroupId,
              message_deduplication_id: `batch-dedup-${idx}`,
            }));

            const batchResult = await queueInstance.sendMessageBatch({
              queue_name: 'fifo-property-test.fifo',
              entries,
            });

            expect(batchResult.successful.length).toBe(messageBodies.length);
            expect(batchResult.failed.length).toBe(0);

            // Receive all messages
            const receivedBodies: string[] = [];
            for (let i = 0; i < messageBodies.length; i++) {
              const response = await queueInstance.receiveMessage({
                queue_name: 'fifo-property-test.fifo',
                max_number_of_messages: 1,
              });

              if (response.messages.length > 0) {
                receivedBodies.push(response.messages[0].body);
                await queueInstance.deleteMessage({
                  queue_name: 'fifo-property-test.fifo',
                  receipt_handle: response.messages[0].receipt_handle!,
                });
              }
            }

            // Assert: order preserved
            expect(receivedBodies).toEqual(messageBodies);
          }
        ),
        { numRuns: 15 }
      );
    });
  });
});

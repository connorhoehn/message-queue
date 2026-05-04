// Property-based tests for FIFO queue ordering invariants

import { QueueInstance } from '../QueueInstance.js';
import type { QueueConfiguration } from '../../types/index.js';
import * as fc from 'fast-check';

describe('QueueInstance FIFO Properties', () => {
  const fifoConfig: QueueConfiguration = {
    queue_name: 'test-fifo-queue',
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 345600,
    delay_seconds: 0,
    max_message_size_bytes: 262144,
    max_inflight_messages: 1000,
    receive_wait_time_seconds: 0,
    fifo_queue: true,
    content_based_deduplication: false,
  };

  function createMockBatchedQueue() {
    const envelopes: any[] = [];
    const inflightLeases: any[] = [];

    return {
      enqueueBatch: async (batch: any[]) => {
        envelopes.push(...batch);
        return { failed: [] };
      },
      leaseBatch: async (_workerId: string, options: any) => {
        const nowMs = options.nowMs ?? Date.now();
        const maxMessages = options.maxMessages ?? 10;
        const leased: any[] = [];

        for (let i = 0; i < Math.min(maxMessages, envelopes.length); i++) {
          const envelope = envelopes.shift();
          if (!envelope) break;

          const lease = {
            envelope,
            attemptCount: 0,
            leaseId: `lease-${Math.random().toString(36).slice(2)}`,
            leaseExpiresAtMs: nowMs + (options.durationMs ?? 30000),
          };
          inflightLeases.push(lease);
          leased.push(lease);
        }

        return leased;
      },
      completeBatch: async (leases: any[]) => {
        leases.forEach((lease) => {
          const idx = inflightLeases.findIndex((l) => l.leaseId === lease.leaseId);
          if (idx !== -1) inflightLeases.splice(idx, 1);
        });
      },
      nackBatch: async (leases: any[], opts?: any) => {
        leases.forEach((lease) => {
          const idx = inflightLeases.findIndex((l) => l.leaseId === lease.leaseId);
          if (idx !== -1) inflightLeases.splice(idx, 1);
          if (opts?.retry) {
            envelopes.unshift(lease.envelope);
          }
        });
      },
      ackBatch: async () => {},
      pendingCount: () => envelopes.length,
      inflightCount: () => inflightLeases.length,
      pending: envelopes,
    };
  }

  it('property: messages within same group arrive in send order', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.string(), { minLength: 5, maxLength: 20 }),
        async (messageBodies) => {
          const mockQueue = createMockBatchedQueue();
          const queueInstance = new QueueInstance(fifoConfig, mockQueue);

          // Send all messages to the same group
          const groupId = 'test-group';
          for (let i = 0; i < messageBodies.length; i++) {
            await queueInstance.sendMessage({
              message_body: messageBodies[i],
              message_group_id: groupId,
              message_deduplication_id: `dedup-${i}`,
            });
          }

          // Receive all messages
          const received: string[] = [];
          for (let i = 0; i < messageBodies.length; i++) {
            const result = await queueInstance.receiveMessage({
              max_number_of_messages: 1,
            });
            if (result.messages && result.messages.length > 0) {
              received.push(result.messages[0].body);
              await queueInstance.deleteMessage({
                receipt_handle: result.messages[0].receipt_handle,
              });
            }
          }

          // Verify order matches send order
          expect(received).toEqual(messageBodies);
        }
      ),
      { numRuns: 50 }
    );
  });

  it('property: deduplication within 5-minute window', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.integer({ min: 0, max: 4 }), { minLength: 10, maxLength: 30 }),
        async (dedupIds) => {
          const mockQueue = createMockBatchedQueue();
          const queueInstance = new QueueInstance(fifoConfig, mockQueue);

          const groupId = 'dedup-test-group';
          const successfullySent: number[] = [];

          // Send messages with potentially duplicate dedup IDs
          // Duplicates will throw DuplicateMessage error (expected behavior)
          for (let i = 0; i < dedupIds.length; i++) {
            try {
              await queueInstance.sendMessage({
                message_body: `msg-${i}`,
                message_group_id: groupId,
                message_deduplication_id: `dedup-${dedupIds[i]}`,
              });
              successfullySent.push(i);
            } catch (error: any) {
              if (!error.message.includes('DuplicateMessage')) {
                throw error; // Rethrow unexpected errors
              }
              // Expected duplicate - skip
            }
          }

          // Receive all messages
          const receivedIndices: number[] = [];
          for (let i = 0; i < successfullySent.length; i++) {
            const result = await queueInstance.receiveMessage({
              max_number_of_messages: 1,
            });
            if (result.messages && result.messages.length > 0) {
              const body = result.messages[0].body;
              const match = body.match(/msg-(\d+)/);
              if (match) {
                receivedIndices.push(parseInt(match[1], 10));
              }
              await queueInstance.deleteMessage({
                receipt_handle: result.messages[0].receipt_handle,
              });
            }
          }

          // Verify received count matches successfully sent count
          expect(receivedIndices.length).toBe(successfullySent.length);

          // Verify dedup IDs in received messages are unique
          const receivedDedupIds = receivedIndices.map((i) => dedupIds[i]);
          const receivedUnique = Array.from(new Set(receivedDedupIds));
          expect(receivedDedupIds).toEqual(receivedUnique);
        }
      ),
      { numRuns: 50 }
    );
  });

  it('property: different message groups can interleave but maintain per-group order', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.record({
            groupId: fc.constantFrom('group-A', 'group-B', 'group-C'),
            body: fc.string(),
          }),
          { minLength: 10, maxLength: 30 }
        ),
        async (messages) => {
          const mockQueue = createMockBatchedQueue();
          const queueInstance = new QueueInstance(fifoConfig, mockQueue);

          // Send all messages
          for (let i = 0; i < messages.length; i++) {
            await queueInstance.sendMessage({
              message_body: messages[i].body,
              message_group_id: messages[i].groupId,
              message_deduplication_id: `dedup-${i}`,
            });
          }

          // Track send order per group
          const sendOrderByGroup = new Map<string, string[]>();
          messages.forEach((msg) => {
            if (!sendOrderByGroup.has(msg.groupId)) {
              sendOrderByGroup.set(msg.groupId, []);
            }
            sendOrderByGroup.get(msg.groupId)!.push(msg.body);
          });

          // Receive all messages
          const receivedByGroup = new Map<string, string[]>();
          for (let i = 0; i < messages.length; i++) {
            const result = await queueInstance.receiveMessage({
              max_number_of_messages: 1,
            });
            if (result.messages && result.messages.length > 0) {
              const msg = result.messages[0];
              const groupId = msg.message_group_id!;
              if (!receivedByGroup.has(groupId)) {
                receivedByGroup.set(groupId, []);
              }
              receivedByGroup.get(groupId)!.push(msg.body);
              await queueInstance.deleteMessage({
                receipt_handle: msg.receipt_handle,
              });
            }
          }

          // Verify per-group ordering
          sendOrderByGroup.forEach((sendOrder, groupId) => {
            const receiveOrder = receivedByGroup.get(groupId) || [];
            expect(receiveOrder).toEqual(sendOrder);
          });
        }
      ),
      { numRuns: 50 }
    );
  });

  it('property: FIFO group lock prevents concurrent processing of same group', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.string(), { minLength: 5, maxLength: 15 }),
        async (messageBodies) => {
          const mockQueue = createMockBatchedQueue();
          const queueInstance = new QueueInstance(fifoConfig, mockQueue);

          const groupId = 'locked-group';

          // Send messages
          for (let i = 0; i < messageBodies.length; i++) {
            await queueInstance.sendMessage({
              message_body: messageBodies[i],
              message_group_id: groupId,
              message_deduplication_id: `dedup-${i}`,
            });
          }

          // Receive first message (locks the group)
          const result1 = await queueInstance.receiveMessage({
            max_number_of_messages: 1,
          });
          expect(result1.messages).toHaveLength(1);

          // Try to receive more from same group (should fail while first is in-flight)
          const result2 = await queueInstance.receiveMessage({
            max_number_of_messages: 10,
          });
          expect(result2.messages?.length ?? 0).toBe(0);

          // Delete first message (unlocks the group)
          if (result1.messages) {
            await queueInstance.deleteMessage({
              receipt_handle: result1.messages[0].receipt_handle,
            });
          }

          // Now should be able to receive next message
          const result3 = await queueInstance.receiveMessage({
            max_number_of_messages: 1,
          });
          expect(result3.messages).toHaveLength(1);
        }
      ),
      { numRuns: 30 }
    );
  });

  it('property: sequence numbers are strictly increasing within a group', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 5, max: 20 }),
        async (messageCount) => {
          const mockQueue = createMockBatchedQueue();
          const queueInstance = new QueueInstance(fifoConfig, mockQueue);

          const groupId = 'sequence-test-group';
          const sequenceNumbers: bigint[] = [];

          // Send messages and collect sequence numbers
          for (let i = 0; i < messageCount; i++) {
            const result = await queueInstance.sendMessage({
              message_body: `msg-${i}`,
              message_group_id: groupId,
              message_deduplication_id: `dedup-${i}`,
            });

            if (result.sequence_number) {
              sequenceNumbers.push(BigInt(result.sequence_number));
            }
          }

          // Verify sequence numbers are strictly increasing
          for (let i = 1; i < sequenceNumbers.length; i++) {
            expect(sequenceNumbers[i]).toBeGreaterThan(sequenceNumbers[i - 1]);
          }
        }
      ),
      { numRuns: 50 }
    );
  });
});

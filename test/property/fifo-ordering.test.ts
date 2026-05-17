// Property-based tests for FIFO ordering invariants — focused on
// concurrent-consumer and interleaved send/receive scenarios that are
// hard to cover with hand-rolled cases.
//
// Invariant under test: across any random set of message groups and any
// interleaving of consumer reads (including concurrent reads from
// multiple consumers), messages within a single message_group_id must
// be received in the order they were sent.

import * as fc from 'fast-check';
import { QueueInstance } from '../../src/services/QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../src/types/index.js';
import type { InternalMessage } from '../../src/services/QueueInstance.js';

const QUEUE_NAME = 'fifo-property.fifo';

function makeFifoQueue(): QueueInstance {
  const config: QueueConfiguration = {
    queue_name: QUEUE_NAME,
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 3600,
    max_message_size_bytes: 262144,
    receive_wait_time_seconds: 0,
    delay_seconds: 0,
    fifo_queue: true,
    content_based_deduplication: false,
  };
  return new QueueInstance(config, new InMemoryBatchedQueue<InternalMessage>());
}

async function receiveAndDelete(
  queue: QueueInstance,
): Promise<{ body: string; group: string | undefined } | null> {
  const r = await queue.receiveMessage({
    queue_name: QUEUE_NAME,
    max_number_of_messages: 1,
    visibility_timeout: 30,
  });
  if (r.messages.length === 0) return null;
  const m = r.messages[0];
  await queue.deleteMessage({
    queue_name: QUEUE_NAME,
    receipt_handle: m.receipt_handle,
  });
  return { body: m.body, group: m.message_group_id };
}

describe('FIFO ordering — property-based invariants', () => {
  it('preserves per-group send order across many groups with concurrent consumers', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.record({
            group: fc.constantFrom('g0', 'g1', 'g2', 'g3'),
            seq: fc.integer({ min: 0, max: 1_000_000 }),
          }),
          { minLength: 8, maxLength: 30 },
        ),
        fc.integer({ min: 1, max: 4 }),
        async (sends, consumerCount) => {
          const queue = makeFifoQueue();
          const sentPerGroup = new Map<string, string[]>();

          for (let i = 0; i < sends.length; i++) {
            const body = `${sends[i].group}-${sends[i].seq}-${i}`;
            await queue.sendMessage({
              queue_name: QUEUE_NAME,
              message_body: body,
              message_group_id: sends[i].group,
              message_deduplication_id: `dedup-${i}`,
            });
            if (!sentPerGroup.has(sends[i].group))
              sentPerGroup.set(sends[i].group, []);
            sentPerGroup.get(sends[i].group)!.push(body);
          }

          const receivedPerGroup = new Map<string, string[]>();
          // Drain via N concurrent consumers until the queue is empty.
          while (true) {
            const batch = await Promise.all(
              Array.from({ length: consumerCount }, () =>
                receiveAndDelete(queue),
              ),
            );
            const got = batch.filter((x): x is { body: string; group: string } =>
              x !== null && x.group !== undefined,
            );
            if (got.length === 0) break;
            for (const { body, group } of got) {
              if (!receivedPerGroup.has(group))
                receivedPerGroup.set(group, []);
              receivedPerGroup.get(group)!.push(body);
            }
          }

          for (const [group, sentList] of sentPerGroup) {
            expect(receivedPerGroup.get(group) ?? []).toEqual(sentList);
          }
        },
      ),
      { numRuns: 25 },
    );
  });

  it('preserves per-group order when sends and receives are interleaved', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.oneof(
            fc.record({
              kind: fc.constant('send' as const),
              group: fc.constantFrom('a', 'b'),
              seq: fc.integer({ min: 0, max: 1_000_000 }),
            }),
            fc.record({ kind: fc.constant('recv' as const) }),
          ),
          { minLength: 10, maxLength: 40 },
        ),
        async (ops) => {
          const queue = makeFifoQueue();
          const sentPerGroup = new Map<string, string[]>();
          const receivedPerGroup = new Map<string, string[]>();
          let sendIdx = 0;

          for (const op of ops) {
            if (op.kind === 'send') {
              const body = `${op.group}-${op.seq}-${sendIdx}`;
              await queue.sendMessage({
                queue_name: QUEUE_NAME,
                message_body: body,
                message_group_id: op.group,
                message_deduplication_id: `dedup-${sendIdx}`,
              });
              if (!sentPerGroup.has(op.group)) sentPerGroup.set(op.group, []);
              sentPerGroup.get(op.group)!.push(body);
              sendIdx++;
            } else {
              const got = await receiveAndDelete(queue);
              if (got !== null && got.group !== undefined) {
                if (!receivedPerGroup.has(got.group))
                  receivedPerGroup.set(got.group, []);
                receivedPerGroup.get(got.group)!.push(got.body);
              }
            }
          }

          // Drain any remaining messages so the comparison is exhaustive.
          while (true) {
            const got = await receiveAndDelete(queue);
            if (got === null) break;
            if (got.group === undefined) continue;
            if (!receivedPerGroup.has(got.group))
              receivedPerGroup.set(got.group, []);
            receivedPerGroup.get(got.group)!.push(got.body);
          }

          for (const [group, sentList] of sentPerGroup) {
            const receivedList = receivedPerGroup.get(group) ?? [];
            // Received list is a prefix-or-equal of sent list (we drained
            // at the end, so it must be equal — but the per-group order
            // must always match position-by-position).
            expect(receivedList).toEqual(sentList);
          }
        },
      ),
      { numRuns: 25 },
    );
  });
});

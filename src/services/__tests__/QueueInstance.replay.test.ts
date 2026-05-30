// Direct unit tests for QueueInstance.replayMessages — covering branches
// gated by service-layer validation (QueueService.replayMessages rejects
// "neither offset nor timestamp" before reaching the instance method) and
// behavioral assertions the integration suite cannot reach (long-poll
// wake-up, partial-failure intent counting).

import { QueueInstance } from '../QueueInstance.js';
import {
  InMemoryBatchedQueue,
  type BatchedQueue,
  type BatchEnqueueResult,
  type BatchLeaseOptions,
  type BatchLease,
  type BatchNackOptions,
  type BatchCompleteResult,
} from 'distributed-core/messaging-queue';
import type { Envelope } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';
import type { InternalMessage } from '../QueueInstance.js';

const baseConfig: QueueConfiguration = {
  queue_name: 'replay-source',
  visibility_timeout_seconds: 30,
  message_retention_period_seconds: 3600,
  max_message_size_bytes: 262144,
  receive_wait_time_seconds: 0,
  delay_seconds: 0,
  fifo_queue: false,
  content_based_deduplication: false,
};

describe('QueueInstance.replayMessages — branches gated by service guards', () => {
  let source: QueueInstance;

  beforeEach(() => {
    source = new QueueInstance(baseConfig, new InMemoryBatchedQueue<InternalMessage>());
  });

  afterEach(async () => {
    await source.shutdown();
  });

  it('returns 0 when neither fromOffset nor fromTimestamp is provided', async () => {
    await source.sendMessage({
      queue_name: baseConfig.queue_name,
      message_body: 'one',
    });

    // QueueService.replayMessages rejects this case at the API boundary, so
    // the instance-level `return 0` branch is otherwise unreachable.
    const count = await source.replayMessages({});

    expect(count).toBe(0);
  });

  it('uses fromOffset and ignores fromTimestamp when both are provided', async () => {
    // Stamp offsets 0..2 with a hard delay so timestamp filtering would
    // produce a different result than offset filtering.
    await source.sendMessage({
      queue_name: baseConfig.queue_name,
      message_body: 'before-boundary',
    });
    await new Promise((resolve) => setTimeout(resolve, 30));
    const boundary = new Date().toISOString();
    await new Promise((resolve) => setTimeout(resolve, 30));
    await source.sendMessage({
      queue_name: baseConfig.queue_name,
      message_body: 'after-boundary-1',
    });
    await source.sendMessage({
      queue_name: baseConfig.queue_name,
      message_body: 'after-boundary-2',
    });

    // fromOffset=0 + fromTimestamp=<after-msg-0> → offset wins, so all 3
    // entries are replayed (not just the 2 past the timestamp boundary).
    const replayed = await source.replayMessages({
      fromOffset: 0,
      fromTimestamp: boundary,
    });

    expect(replayed).toBe(3);
  });

  it('wakes a long-poll waiter parked on the target queue when replay enqueues', async () => {
    // Source has one message in its log; target is empty with a long-poll
    // waiter parked. Replay into target must fire 'message-available' on the
    // target's waitEmitter so the waiter resolves before its timeout.
    await source.sendMessage({
      queue_name: baseConfig.queue_name,
      message_body: 'wake-me',
    });
    // Drain source so its pending state doesn't interfere — replay reads
    // from messageLog, not from the live queue.
    const drain = await source.receiveMessage({
      queue_name: baseConfig.queue_name,
      max_number_of_messages: 1,
    });
    await source.deleteMessage({
      queue_name: baseConfig.queue_name,
      receipt_handle: drain.messages[0].receipt_handle!,
    });

    const targetConfig: QueueConfiguration = { ...baseConfig, queue_name: 'replay-target' };
    const target = new QueueInstance(targetConfig, new InMemoryBatchedQueue<InternalMessage>());

    const longPoll = target.receiveMessage({
      queue_name: 'replay-target',
      max_number_of_messages: 1,
      wait_time_seconds: 5,
    });

    // Yield so the long-poll registers its listener before we replay.
    await new Promise((resolve) => setImmediate(resolve));

    const t0 = Date.now();
    const replayed = await source.replayMessages({ fromOffset: 0, targetQueue: target });
    expect(replayed).toBe(1);

    const result = await longPoll;
    const elapsed = Date.now() - t0;

    expect(result.messages).toHaveLength(1);
    expect(result.messages[0].body).toBe('wake-me');
    // Wake-up should arrive well under the 5s timeout — anything > ~1s
    // indicates the emit branch did not fire and we ran out the clock.
    expect(elapsed).toBeLessThan(2000);

    await target.shutdown();
  });

  it('resets approximate_receive_count to 0 on the replayed envelope body', async () => {
    // The replay path writes `body: { ...message, approximate_receive_count: 0 }`
    // even when the source log entry was mutated to a non-zero count. We mutate
    // the log entry directly because the receive path computes ARC from
    // attemptCount and does not write it back to the body.
    await source.sendMessage({
      queue_name: baseConfig.queue_name,
      message_body: 'reset-me',
    });

    const log = (source as unknown as { messageLog: Array<{ message: InternalMessage }> })
      .messageLog;
    expect(log).toHaveLength(1);
    log[0].message.approximate_receive_count = 7;

    const captured: Array<Envelope<InternalMessage>> = [];
    const targetConfig: QueueConfiguration = { ...baseConfig, queue_name: 'replay-target-reset' };
    const capturingQueue = new InMemoryBatchedQueue<InternalMessage>();
    const wrappedQueue: BatchedQueue<InternalMessage> = {
      enqueueBatch: async (envs) => {
        captured.push(...envs);
        return capturingQueue.enqueueBatch(envs);
      },
      leaseBatch: (workerId, opts) => capturingQueue.leaseBatch(workerId, opts),
      completeBatch: (leases) => capturingQueue.completeBatch(leases),
      nackBatch: (leases, opts) => capturingQueue.nackBatch(leases, opts),
      inspectPending: (filter) => capturingQueue.inspectPending(filter),
    };
    const target = new QueueInstance(targetConfig, wrappedQueue);

    const replayed = await source.replayMessages({ fromOffset: 0, targetQueue: target });
    expect(replayed).toBe(1);

    expect(captured).toHaveLength(1);
    expect(captured[0].body.approximate_receive_count).toBe(0);

    await target.shutdown();
  });

  it('assigns a fresh envelope id but preserves the original message_id in the body', async () => {
    // replayMessages stamps `id: uuidv4()` on each envelope but spreads the
    // original message into the body, so `body.message_id` must remain the
    // original send-time id. Consumers identify messages by message_id, so a
    // regression here would cause replay to surface different identities than
    // the originals.
    const sendResult = await source.sendMessage({
      queue_name: baseConfig.queue_name,
      message_body: 'preserve-my-id',
    });
    const originalMessageId = sendResult.message_id;

    const captured: Array<Envelope<InternalMessage>> = [];
    const targetConfig: QueueConfiguration = { ...baseConfig, queue_name: 'replay-target-ids' };
    const capturingQueue = new InMemoryBatchedQueue<InternalMessage>();
    const wrappedQueue: BatchedQueue<InternalMessage> = {
      enqueueBatch: async (envs) => {
        captured.push(...envs);
        return capturingQueue.enqueueBatch(envs);
      },
      leaseBatch: (workerId, opts) => capturingQueue.leaseBatch(workerId, opts),
      completeBatch: (leases) => capturingQueue.completeBatch(leases),
      nackBatch: (leases, opts) => capturingQueue.nackBatch(leases, opts),
      inspectPending: (filter) => capturingQueue.inspectPending(filter),
    };
    const target = new QueueInstance(targetConfig, wrappedQueue);

    const replayed = await source.replayMessages({ fromOffset: 0, targetQueue: target });
    expect(replayed).toBe(1);

    expect(captured).toHaveLength(1);
    expect(captured[0].body.message_id).toBe(originalMessageId);
    // Envelope id is a fresh uuid, distinct from the preserved message_id.
    expect(captured[0].id).not.toBe(originalMessageId);
    expect(captured[0].id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-/);

    // End-to-end: receiver on target sees the original message_id too.
    const received = await target.receiveMessage({
      queue_name: 'replay-target-ids',
      max_number_of_messages: 1,
    });
    expect(received.messages).toHaveLength(1);
    expect(received.messages[0].message_id).toBe(originalMessageId);

    await target.shutdown();
  });

  it('returns entries.length (intent count) even when target enqueueBatch fails every envelope', async () => {
    // Send three messages so the log has three entries to replay.
    for (let i = 0; i < 3; i++) {
      await source.sendMessage({
        queue_name: baseConfig.queue_name,
        message_body: `msg-${i}`,
      });
    }

    // Target wraps a real InMemoryBatchedQueue but overrides enqueueBatch
    // to reject every envelope. replayMessages should still return 3 —
    // the current contract is "messages_replayed = entries the caller
    // asked us to replay", not "envelopes successfully landed".
    const inner = new InMemoryBatchedQueue<InternalMessage>();
    const failingBatchedQueue: BatchedQueue<InternalMessage> = {
      enqueueBatch: async (
        envs: ReadonlyArray<Envelope<InternalMessage>>,
      ): Promise<BatchEnqueueResult> => ({
        accepted: [],
        failed: envs.map((env, index) => ({ index, id: env.id, reason: 'simulated' })),
      }),
      leaseBatch: (
        workerId: string,
        opts: BatchLeaseOptions,
      ): Promise<ReadonlyArray<BatchLease<InternalMessage>>> =>
        inner.leaseBatch(workerId, opts),
      completeBatch: (
        leases: ReadonlyArray<BatchLease<InternalMessage>>,
      ): Promise<BatchCompleteResult> => inner.completeBatch(leases),
      nackBatch: (
        leases: ReadonlyArray<BatchLease<InternalMessage>>,
        opts?: BatchNackOptions,
      ): Promise<BatchCompleteResult> => inner.nackBatch(leases, opts),
      inspectPending: (filter) => inner.inspectPending(filter),
    };

    const targetConfig: QueueConfiguration = { ...baseConfig, queue_name: 'replay-target-fail' };
    const target = new QueueInstance(targetConfig, failingBatchedQueue);

    const replayed = await source.replayMessages({ fromOffset: 0, targetQueue: target });

    // Documents the current "intent count" contract — see acceptance
    // criteria on hub#1135. If a future change makes replayMessages return
    // the successful count instead, this assertion needs updating.
    expect(replayed).toBe(3);

    // Target queue should be empty — no successful enqueues.
    const drain = await target.receiveMessage({
      queue_name: 'replay-target-fail',
      max_number_of_messages: 10,
    });
    expect(drain.messages).toHaveLength(0);

    await target.shutdown();
  });
});

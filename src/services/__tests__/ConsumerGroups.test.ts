// Phase 4 (wave9-e): Consumer-group scaffold integration tests.
//
// Three cases per spec:
//   1. Two groups, same queue — each group receives the same message independently (fan-out).
//   2. Within one group, two concurrent receives compete (competing-consumer within-group).
//   3. Backward compat — omit consumerGroupId; behavior is identical to pre-Phase-4.
//
// All tests run entirely in-process (InMemoryBatchedQueue; no DDB, no network).

import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import { QueueInstance } from '../QueueInstance.js';
import type { QueueConfiguration } from '../../types/index.js';

// Minimal config shared across tests.
const BASE_CONFIG: QueueConfiguration = {
  queue_name: 'test-cg-queue',
  visibility_timeout_seconds: 30,
  message_retention_period_seconds: 345600,
  max_message_size_bytes: 262144,
  receive_wait_time_seconds: 0,
  delay_seconds: 0,
  fifo_queue: false,
  content_based_deduplication: false,
};

function makeQueue(name = 'test-cg-queue'): QueueInstance {
  const config = { ...BASE_CONFIG, queue_name: name };
  const bq = new InMemoryBatchedQueue<any>();
  return new QueueInstance(config, bq);
}

// ---------------------------------------------------------------------------
// Test 1: Fan-out — two groups each receive the same message independently.
// ---------------------------------------------------------------------------
describe('ConsumerGroups — fan-out semantics', () => {
  test('group-A and group-B each receive the same message independently', async () => {
    const qi = makeQueue('fanout-queue');

    // Pre-register both groups BEFORE the message is sent so the fan-out
    // includes them. Registration happens lazily on first receive call;
    // we trigger it here with an empty poll.
    await qi.receiveMessage({ queue_name: 'fanout-queue', consumer_group_id: 'group-A' });
    await qi.receiveMessage({ queue_name: 'fanout-queue', consumer_group_id: 'group-B' });

    // Send a message. It should be fanned out to both group shadow queues.
    const sent = await qi.sendMessage({
      queue_name: 'fanout-queue',
      message_body: JSON.stringify({ event: 'pipeline.run.completed', runId: '42' }),
    });

    // Group A receives the message.
    const respA = await qi.receiveMessage({
      queue_name: 'fanout-queue',
      consumer_group_id: 'group-A',
    });
    expect(respA.messages).toHaveLength(1);
    expect(respA.messages[0].message_id).toBe(sent.message_id);

    // Group B also receives the same message independently (fan-out).
    const respB = await qi.receiveMessage({
      queue_name: 'fanout-queue',
      consumer_group_id: 'group-B',
    });
    expect(respB.messages).toHaveLength(1);
    expect(respB.messages[0].message_id).toBe(sent.message_id);

    // The two receipt handles are distinct (separate lease namespaces).
    expect(respA.messages[0].receipt_handle).not.toBe(respB.messages[0].receipt_handle);

    // Group receipt handles use the `grp:<groupId>:` prefix.
    expect(respA.messages[0].receipt_handle).toMatch(/^grp:group-A:/);
    expect(respB.messages[0].receipt_handle).toMatch(/^grp:group-B:/);

    await qi.shutdown();
  });

  test('group-A does not consume group-B messages and vice versa', async () => {
    const qi = makeQueue('isolation-queue');

    // Register both groups.
    await qi.receiveMessage({ queue_name: 'isolation-queue', consumer_group_id: 'group-A' });
    await qi.receiveMessage({ queue_name: 'isolation-queue', consumer_group_id: 'group-B' });

    // Send two messages.
    await qi.sendMessage({ queue_name: 'isolation-queue', message_body: 'msg-1' });
    await qi.sendMessage({ queue_name: 'isolation-queue', message_body: 'msg-2' });

    // Group A receives both.
    const a1 = await qi.receiveMessage({ queue_name: 'isolation-queue', consumer_group_id: 'group-A', max_number_of_messages: 2 });
    expect(a1.messages).toHaveLength(2);

    // Group B still receives both independently.
    const b1 = await qi.receiveMessage({ queue_name: 'isolation-queue', consumer_group_id: 'group-B', max_number_of_messages: 2 });
    expect(b1.messages).toHaveLength(2);

    await qi.shutdown();
  });
});

// ---------------------------------------------------------------------------
// Test 2: Competing-consumer within a group.
// ---------------------------------------------------------------------------
describe('ConsumerGroups — competing-consumer within-group semantics', () => {
  test('two concurrent receives within the same group each get a different message', async () => {
    const qi = makeQueue('compete-queue');

    // Register group before messages.
    await qi.receiveMessage({ queue_name: 'compete-queue', consumer_group_id: 'audit-group' });

    // Send two messages.
    const s1 = await qi.sendMessage({ queue_name: 'compete-queue', message_body: 'evt-1' });
    const s2 = await qi.sendMessage({ queue_name: 'compete-queue', message_body: 'evt-2' });

    // Two receivers within the same group.
    const r1 = await qi.receiveMessage({
      queue_name: 'compete-queue',
      consumer_group_id: 'audit-group',
    });
    const r2 = await qi.receiveMessage({
      queue_name: 'compete-queue',
      consumer_group_id: 'audit-group',
    });

    // Each gets exactly one message.
    expect(r1.messages).toHaveLength(1);
    expect(r2.messages).toHaveLength(1);

    // They receive different messages (competing consumers).
    const ids = new Set([r1.messages[0].message_id, r2.messages[0].message_id]);
    expect(ids).toContain(s1.message_id);
    expect(ids).toContain(s2.message_id);
    expect(r1.messages[0].message_id).not.toBe(r2.messages[0].message_id);

    await qi.shutdown();
  });

  test('third receive within same group returns empty when both messages are in-flight', async () => {
    const qi = makeQueue('compete-empty-queue');

    await qi.receiveMessage({ queue_name: 'compete-empty-queue', consumer_group_id: 'grp' });

    await qi.sendMessage({ queue_name: 'compete-empty-queue', message_body: 'msg-1' });
    await qi.sendMessage({ queue_name: 'compete-empty-queue', message_body: 'msg-2' });

    // Both in-flight.
    await qi.receiveMessage({ queue_name: 'compete-empty-queue', consumer_group_id: 'grp' });
    await qi.receiveMessage({ queue_name: 'compete-empty-queue', consumer_group_id: 'grp' });

    // Third receive: nothing left.
    const r3 = await qi.receiveMessage({ queue_name: 'compete-empty-queue', consumer_group_id: 'grp' });
    expect(r3.messages).toHaveLength(0);

    await qi.shutdown();
  });
});

// ---------------------------------------------------------------------------
// Test 3: Backward compat — omitting consumerGroupId behaves as before.
// ---------------------------------------------------------------------------
describe('ConsumerGroups — backward compatibility (no consumer_group_id)', () => {
  test('omitting consumer_group_id preserves legacy competing-consumer semantics', async () => {
    const qi = makeQueue('legacy-queue');

    const sent = await qi.sendMessage({
      queue_name: 'legacy-queue',
      message_body: JSON.stringify({ data: 'hello' }),
    });

    // No consumerGroupId — classic receive.
    const resp = await qi.receiveMessage({ queue_name: 'legacy-queue' });
    expect(resp.messages).toHaveLength(1);
    expect(resp.messages[0].message_id).toBe(sent.message_id);

    // Receipt handle uses the legacy format (no grp: prefix).
    expect(resp.messages[0].receipt_handle).not.toMatch(/^grp:/);

    await qi.shutdown();
  });

  test('legacy receive is not affected by group registrations on the same queue', async () => {
    const qi = makeQueue('mixed-queue');

    // Register a group.
    await qi.receiveMessage({ queue_name: 'mixed-queue', consumer_group_id: 'observer' });

    // Send a message — fanned out to the group AND the main queue.
    const sent = await qi.sendMessage({ queue_name: 'mixed-queue', message_body: 'data' });

    // Legacy receive still works.
    const legacy = await qi.receiveMessage({ queue_name: 'mixed-queue' });
    expect(legacy.messages).toHaveLength(1);
    expect(legacy.messages[0].message_id).toBe(sent.message_id);

    // Group also received it.
    const group = await qi.receiveMessage({ queue_name: 'mixed-queue', consumer_group_id: 'observer' });
    expect(group.messages).toHaveLength(1);
    expect(group.messages[0].message_id).toBe(sent.message_id);

    await qi.shutdown();
  });

  test('second legacy receive returns empty when message is in-flight', async () => {
    const qi = makeQueue('inflight-queue');

    await qi.sendMessage({ queue_name: 'inflight-queue', message_body: 'data' });

    // First receive takes the lease.
    await qi.receiveMessage({ queue_name: 'inflight-queue' });

    // Second receive: no messages available (in-flight, not yet ack'd).
    const second = await qi.receiveMessage({ queue_name: 'inflight-queue' });
    expect(second.messages).toHaveLength(0);

    await qi.shutdown();
  });
});

// wave20-b: Multi-group fan-out integration tests.
//
// Covers the five scenarios specified in Wave 20 Stream B:
//   1. Two groups registered; send 3 messages; each group independently
//      receives all 3 (not competing).
//   2. Group A deletes a message; group B can still receive it (isolation).
//   3. Group registered after messages were sent does NOT see pre-registration
//      messages (fan-out-on-send, not backfill).
//   4. Non-group receive still works normally (main queue unaffected).
//   5. Group unregistered; subsequent sends don't fan-out to it.
//
// All tests run entirely in-process (no DDB, no network).

import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import { QueueInstance } from '../QueueInstance.js';
import type { QueueConfiguration } from '../../types/index.js';

const BASE_CONFIG: QueueConfiguration = {
  queue_name: 'test-mfanout',
  visibility_timeout_seconds: 30,
  message_retention_period_seconds: 345600,
  max_message_size_bytes: 262144,
  receive_wait_time_seconds: 0,
  delay_seconds: 0,
  fifo_queue: false,
  content_based_deduplication: false,
};

function makeQueue(name = 'test-mfanout'): QueueInstance {
  const config = { ...BASE_CONFIG, queue_name: name };
  const bq = new InMemoryBatchedQueue<any>();
  return new QueueInstance(config, bq);
}

// ---------------------------------------------------------------------------
// Test 1: Two groups registered before send — each gets all 3 messages.
// ---------------------------------------------------------------------------
describe('MultiGroupFanOut — scenario 1: each group receives all messages independently', () => {
  test('two groups each receive all 3 messages independently (not competing)', async () => {
    const qi = makeQueue('s1-queue');

    // Explicitly register both groups before any messages are sent.
    qi.registerConsumerGroup('alpha');
    qi.registerConsumerGroup('beta');

    // Send 3 messages.
    const s1 = await qi.sendMessage({ queue_name: 's1-queue', message_body: 'msg-1' });
    const s2 = await qi.sendMessage({ queue_name: 's1-queue', message_body: 'msg-2' });
    const s3 = await qi.sendMessage({ queue_name: 's1-queue', message_body: 'msg-3' });
    const sentIds = new Set([s1.message_id, s2.message_id, s3.message_id]);

    // Group alpha receives all 3.
    const alphaResp = await qi.receiveMessage({
      queue_name: 's1-queue',
      consumer_group_id: 'alpha',
      max_number_of_messages: 10,
    });
    expect(alphaResp.messages).toHaveLength(3);
    const alphaIds = new Set(alphaResp.messages.map((m) => m.message_id));
    expect(alphaIds).toEqual(sentIds);

    // Group beta also receives all 3 independently.
    const betaResp = await qi.receiveMessage({
      queue_name: 's1-queue',
      consumer_group_id: 'beta',
      max_number_of_messages: 10,
    });
    expect(betaResp.messages).toHaveLength(3);
    const betaIds = new Set(betaResp.messages.map((m) => m.message_id));
    expect(betaIds).toEqual(sentIds);

    await qi.shutdown();
  });
});

// ---------------------------------------------------------------------------
// Test 2: Group A deletes; group B still receives.
// ---------------------------------------------------------------------------
describe('MultiGroupFanOut — scenario 2: delete in group-A does not affect group-B', () => {
  test('group-A deletes its copy; group-B still receives the message', async () => {
    const qi = makeQueue('s2-queue');

    qi.registerConsumerGroup('g-a');
    qi.registerConsumerGroup('g-b');

    const sent = await qi.sendMessage({ queue_name: 's2-queue', message_body: 'payload' });

    // Group A receives and deletes its copy.
    const aResp = await qi.receiveMessage({
      queue_name: 's2-queue',
      consumer_group_id: 'g-a',
    });
    expect(aResp.messages).toHaveLength(1);
    expect(aResp.messages[0].message_id).toBe(sent.message_id);

    await qi.deleteMessage({
      queue_name: 's2-queue',
      receipt_handle: aResp.messages[0].receipt_handle,
    });

    // Group B can still receive its independent copy.
    const bResp = await qi.receiveMessage({
      queue_name: 's2-queue',
      consumer_group_id: 'g-b',
    });
    expect(bResp.messages).toHaveLength(1);
    expect(bResp.messages[0].message_id).toBe(sent.message_id);

    // Group B deletes its copy too (should not throw).
    await expect(
      qi.deleteMessage({
        queue_name: 's2-queue',
        receipt_handle: bResp.messages[0].receipt_handle,
      }),
    ).resolves.toEqual({ success: true });

    // Verify receipt handles are isolated (different namespaces).
    expect(aResp.messages[0].receipt_handle).not.toBe(bResp.messages[0].receipt_handle);
    expect(aResp.messages[0].receipt_handle).toMatch(/^grp:g-a:/);
    expect(bResp.messages[0].receipt_handle).toMatch(/^grp:g-b:/);

    await qi.shutdown();
  });

  test('deleting with a group receipt handle does not remove message from main queue', async () => {
    const qi = makeQueue('s2b-queue');

    qi.registerConsumerGroup('observer');

    const sent = await qi.sendMessage({ queue_name: 's2b-queue', message_body: 'data' });

    // Observer receives and deletes its group copy.
    const gResp = await qi.receiveMessage({
      queue_name: 's2b-queue',
      consumer_group_id: 'observer',
    });
    expect(gResp.messages).toHaveLength(1);
    await qi.deleteMessage({
      queue_name: 's2b-queue',
      receipt_handle: gResp.messages[0].receipt_handle,
    });

    // Main queue still has the message (separate queue, unaffected by group delete).
    const legacyResp = await qi.receiveMessage({ queue_name: 's2b-queue' });
    expect(legacyResp.messages).toHaveLength(1);
    expect(legacyResp.messages[0].message_id).toBe(sent.message_id);

    await qi.shutdown();
  });
});

// ---------------------------------------------------------------------------
// Test 3: Group registered after messages were sent — no backfill.
// ---------------------------------------------------------------------------
describe('MultiGroupFanOut — scenario 3: late-registered group sees no pre-registration messages', () => {
  test('group registered after messages are sent does NOT receive those messages', async () => {
    const qi = makeQueue('s3-queue');

    // Send messages BEFORE registering the group.
    await qi.sendMessage({ queue_name: 's3-queue', message_body: 'pre-1' });
    await qi.sendMessage({ queue_name: 's3-queue', message_body: 'pre-2' });

    // Register the group after the messages are already in the main queue.
    qi.registerConsumerGroup('late-group');

    // Send one more message after registration — this one should be fan-out'd.
    const postSent = await qi.sendMessage({ queue_name: 's3-queue', message_body: 'post-1' });

    // Late group should only see the post-registration message.
    const resp = await qi.receiveMessage({
      queue_name: 's3-queue',
      consumer_group_id: 'late-group',
      max_number_of_messages: 10,
    });
    expect(resp.messages).toHaveLength(1);
    expect(resp.messages[0].message_id).toBe(postSent.message_id);
    expect(resp.messages[0].body).toBe('post-1');

    await qi.shutdown();
  });
});

// ---------------------------------------------------------------------------
// Test 4: Non-group receive is unaffected by group fan-out.
// ---------------------------------------------------------------------------
describe('MultiGroupFanOut — scenario 4: main queue unaffected by group registrations', () => {
  test('legacy receives work normally when groups are registered', async () => {
    const qi = makeQueue('s4-queue');

    qi.registerConsumerGroup('watcher-1');
    qi.registerConsumerGroup('watcher-2');

    const s1 = await qi.sendMessage({ queue_name: 's4-queue', message_body: 'a' });
    const s2 = await qi.sendMessage({ queue_name: 's4-queue', message_body: 'b' });

    // Legacy (non-group) receives compete for the 2 messages.
    const r1 = await qi.receiveMessage({ queue_name: 's4-queue' });
    const r2 = await qi.receiveMessage({ queue_name: 's4-queue' });

    expect(r1.messages).toHaveLength(1);
    expect(r2.messages).toHaveLength(1);

    const legacyIds = new Set([r1.messages[0].message_id, r2.messages[0].message_id]);
    expect(legacyIds).toContain(s1.message_id);
    expect(legacyIds).toContain(s2.message_id);

    // Third legacy receive: nothing left in main queue.
    const r3 = await qi.receiveMessage({ queue_name: 's4-queue' });
    expect(r3.messages).toHaveLength(0);

    // Group watchers still each receive both messages independently.
    const w1a = await qi.receiveMessage({
      queue_name: 's4-queue',
      consumer_group_id: 'watcher-1',
      max_number_of_messages: 10,
    });
    expect(w1a.messages).toHaveLength(2);

    const w2a = await qi.receiveMessage({
      queue_name: 's4-queue',
      consumer_group_id: 'watcher-2',
      max_number_of_messages: 10,
    });
    expect(w2a.messages).toHaveLength(2);

    // Legacy receipt handles do not carry the grp: prefix.
    expect(r1.messages[0].receipt_handle).not.toMatch(/^grp:/);
    expect(r2.messages[0].receipt_handle).not.toMatch(/^grp:/);

    await qi.shutdown();
  });
});

// ---------------------------------------------------------------------------
// Test 5: Group unregistered; subsequent sends don't fan-out to it.
// ---------------------------------------------------------------------------
describe('MultiGroupFanOut — scenario 5: unregistered group no longer receives messages', () => {
  test('messages sent after unregisterConsumerGroup are not delivered to the group', async () => {
    const qi = makeQueue('s5-queue');

    qi.registerConsumerGroup('temp-group');

    // Send one message while the group is active — should fan-out.
    const before = await qi.sendMessage({ queue_name: 's5-queue', message_body: 'before-unreg' });

    // Unregister the group.
    qi.unregisterConsumerGroup('temp-group');

    // Send another message — should NOT fan-out to temp-group anymore.
    await qi.sendMessage({ queue_name: 's5-queue', message_body: 'after-unreg' });

    // Re-register so we can query the group queue (now starts fresh/empty).
    qi.registerConsumerGroup('temp-group');

    // The group was re-created empty; it should see nothing (the pre-unreg
    // message's shadow queue was discarded; the post-unreg message was not
    // fanned out; the new registration starts fresh).
    const resp = await qi.receiveMessage({
      queue_name: 's5-queue',
      consumer_group_id: 'temp-group',
      max_number_of_messages: 10,
    });
    expect(resp.messages).toHaveLength(0);

    // Sanity: the message with id `before.message_id` was sent while the
    // group existed but the shadow queue is gone now — main queue still has it.
    const legacyResp = await qi.receiveMessage({
      queue_name: 's5-queue',
      max_number_of_messages: 10,
    });
    expect(legacyResp.messages).toHaveLength(2);
    const legacyBodies = legacyResp.messages.map((m) => m.body);
    expect(legacyBodies).toContain('before-unreg');
    expect(legacyBodies).toContain('after-unreg');

    // Suppress unused-variable lint: before.message_id is intentionally
    // checked only indirectly via the legacy receive count.
    void before;

    await qi.shutdown();
  });

  test('unregistering one group does not affect other registered groups', async () => {
    const qi = makeQueue('s5b-queue');

    qi.registerConsumerGroup('keep-group');
    qi.registerConsumerGroup('drop-group');

    const s1 = await qi.sendMessage({ queue_name: 's5b-queue', message_body: 'shared' });

    // Both groups receive the first message.
    const keep1 = await qi.receiveMessage({
      queue_name: 's5b-queue',
      consumer_group_id: 'keep-group',
    });
    expect(keep1.messages).toHaveLength(1);

    const drop1 = await qi.receiveMessage({
      queue_name: 's5b-queue',
      consumer_group_id: 'drop-group',
    });
    expect(drop1.messages).toHaveLength(1);
    expect(drop1.messages[0].message_id).toBe(s1.message_id);

    // Drop one group.
    qi.unregisterConsumerGroup('drop-group');

    // Send another message — only keep-group should receive it.
    const s2 = await qi.sendMessage({ queue_name: 's5b-queue', message_body: 'only-keep' });

    const keep2 = await qi.receiveMessage({
      queue_name: 's5b-queue',
      consumer_group_id: 'keep-group',
    });
    expect(keep2.messages).toHaveLength(1);
    expect(keep2.messages[0].message_id).toBe(s2.message_id);

    // Re-register drop-group fresh — it should not see s2.
    qi.registerConsumerGroup('drop-group');
    const drop2 = await qi.receiveMessage({
      queue_name: 's5b-queue',
      consumer_group_id: 'drop-group',
      max_number_of_messages: 10,
    });
    expect(drop2.messages).toHaveLength(0);

    await qi.shutdown();
  });
});

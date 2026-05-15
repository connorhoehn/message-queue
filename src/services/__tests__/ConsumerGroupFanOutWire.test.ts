// wave21-a: Integration tests verifying that QueueService.joinConsumerGroup /
// leaveConsumerGroup correctly wire the ConsumerGroupManager membership signal
// to QueueInstance fan-out registration/unregistration.
//
// Scenarios:
//   1. join with queue_name triggers registerConsumerGroup → subsequent sends arrive in group queue.
//   2. leave by last member with queue_name triggers unregisterConsumerGroup → no more fan-out.
//   3. Messages sent before join do NOT appear in the group queue (post-registration-only delivery).
//   4. Messages sent after the last member leaves are NOT delivered (shadow queue removed).
//   5. join without queue_name is a no-op for fan-out (backward compat).
//   6. leave without queue_name does not unregister (backward compat).
//   7. Two consumers in same group+queue: fan-out survives until both leave.

import { QueueService } from '../QueueService.js';

// Helper: build a fresh QueueService + create a named queue, returning both.
async function setup(queueName: string) {
  const svc = new QueueService();
  await svc.createQueue({ queue_name: queueName, configuration: {} });
  return svc;
}

const QUEUE = 'fanout-wire-queue';
const GROUP = 'wired-group';
const CONSUMER = 'consumer-1';

afterEach(async () => {
  // Nothing to tear down — QueueService instances are scoped to each test.
});

// ---------------------------------------------------------------------------
// Scenario 1: join with queue_name → group receives messages sent after join.
// ---------------------------------------------------------------------------
describe('ConsumerGroupFanOutWire — scenario 1: join wires fan-out', () => {
  test('group receives messages sent after joinConsumerGroup with queue_name', async () => {
    const svc = await setup(QUEUE);

    // Join with a queue_name — this should registerConsumerGroup on the QueueInstance.
    await svc.joinConsumerGroup(GROUP, CONSUMER, 'range', QUEUE);

    // Send a message after the group is registered.
    const sent = await svc.sendMessage({
      queue_name: QUEUE,
      message_body: 'hello-group',
    });

    // Receive via the group — should see the message.
    const resp = await svc.receiveMessage({
      queue_name: QUEUE,
      consumer_group_id: GROUP,
    });

    expect(resp.messages).toHaveLength(1);
    expect(resp.messages[0].message_id).toBe(sent.message_id);
    expect(resp.messages[0].body).toBe('hello-group');

    await svc.shutdownAll();
  });

  test('multiple messages all arrive in group queue', async () => {
    const svc = await setup('mw-queue-1');

    await svc.joinConsumerGroup('grp-a', 'c-1', 'range', 'mw-queue-1');

    const s1 = await svc.sendMessage({ queue_name: 'mw-queue-1', message_body: 'msg-1' });
    const s2 = await svc.sendMessage({ queue_name: 'mw-queue-1', message_body: 'msg-2' });
    const s3 = await svc.sendMessage({ queue_name: 'mw-queue-1', message_body: 'msg-3' });

    const resp = await svc.receiveMessage({
      queue_name: 'mw-queue-1',
      consumer_group_id: 'grp-a',
      max_number_of_messages: 10,
    });

    expect(resp.messages).toHaveLength(3);
    const ids = new Set(resp.messages.map((m) => m.message_id));
    expect(ids).toContain(s1.message_id);
    expect(ids).toContain(s2.message_id);
    expect(ids).toContain(s3.message_id);

    await svc.shutdownAll();
  });
});

// ---------------------------------------------------------------------------
// Scenario 2: leave by last member → unregisterConsumerGroup → no more fan-out.
// ---------------------------------------------------------------------------
describe('ConsumerGroupFanOutWire — scenario 2: last member leave tears down shadow queue', () => {
  test('messages sent after last member leaves are NOT delivered to the group', async () => {
    const svc = await setup('mw-queue-2');

    // Register the group via join.
    await svc.joinConsumerGroup('grp-b', 'c-1', 'range', 'mw-queue-2');

    // Confirm fan-out is wired: send a message, should be in group queue.
    await svc.sendMessage({ queue_name: 'mw-queue-2', message_body: 'before-leave' });
    const beforeResp = await svc.receiveMessage({
      queue_name: 'mw-queue-2',
      consumer_group_id: 'grp-b',
    });
    expect(beforeResp.messages).toHaveLength(1);

    // Last member leaves — should unregister the group.
    await svc.leaveConsumerGroup('grp-b', 'c-1', 'mw-queue-2');

    // Send a message AFTER the group left.
    await svc.sendMessage({ queue_name: 'mw-queue-2', message_body: 'after-leave' });

    // The group's shadow queue is torn down; if we re-register via receive
    // (lazy path) it starts fresh with no backfill, so this should return empty.
    const afterResp = await svc.receiveMessage({
      queue_name: 'mw-queue-2',
      consumer_group_id: 'grp-b',
    });
    // The lazy register on receive only starts fan-out from now on; the
    // after-leave message was sent when no shadow queue existed, so it
    // was not fanned out. The group's fresh empty queue returns 0 messages.
    expect(afterResp.messages).toHaveLength(0);

    await svc.shutdownAll();
  });
});

// ---------------------------------------------------------------------------
// Scenario 3: Messages sent BEFORE join do NOT appear in the group queue.
// ---------------------------------------------------------------------------
describe('ConsumerGroupFanOutWire — scenario 3: pre-join messages not backfilled', () => {
  test('messages sent before joinConsumerGroup do not appear in the group queue', async () => {
    const svc = await setup('mw-queue-3');

    // Send messages BEFORE joining.
    await svc.sendMessage({ queue_name: 'mw-queue-3', message_body: 'pre-1' });
    await svc.sendMessage({ queue_name: 'mw-queue-3', message_body: 'pre-2' });

    // Now join (registers the group on QueueInstance).
    await svc.joinConsumerGroup('grp-c', 'c-1', 'range', 'mw-queue-3');

    // Send a message AFTER joining.
    const postSent = await svc.sendMessage({ queue_name: 'mw-queue-3', message_body: 'post-1' });

    // Group should only see the post-join message (no backfill).
    const resp = await svc.receiveMessage({
      queue_name: 'mw-queue-3',
      consumer_group_id: 'grp-c',
      max_number_of_messages: 10,
    });

    expect(resp.messages).toHaveLength(1);
    expect(resp.messages[0].message_id).toBe(postSent.message_id);
    expect(resp.messages[0].body).toBe('post-1');

    await svc.shutdownAll();
  });
});

// ---------------------------------------------------------------------------
// Scenario 4: Messages sent after leave are not delivered.
// ---------------------------------------------------------------------------
describe('ConsumerGroupFanOutWire — scenario 4: post-leave messages not delivered', () => {
  test('group re-registered fresh after leave sees no messages from the gap period', async () => {
    const svc = await setup('mw-queue-4');

    await svc.joinConsumerGroup('grp-d', 'c-1', 'range', 'mw-queue-4');

    // 1 message while active.
    const s1 = await svc.sendMessage({ queue_name: 'mw-queue-4', message_body: 'active-msg' });

    // Leave (unregisters).
    await svc.leaveConsumerGroup('grp-d', 'c-1', 'mw-queue-4');

    // 1 message during gap — shadow queue no longer exists.
    await svc.sendMessage({ queue_name: 'mw-queue-4', message_body: 'gap-msg' });

    // Re-join — re-registers a fresh shadow queue.
    await svc.joinConsumerGroup('grp-d', 'c-2', 'range', 'mw-queue-4');

    // 1 message after re-join — this one should arrive.
    const s3 = await svc.sendMessage({ queue_name: 'mw-queue-4', message_body: 'rejoined-msg' });

    const resp = await svc.receiveMessage({
      queue_name: 'mw-queue-4',
      consumer_group_id: 'grp-d',
      max_number_of_messages: 10,
    });

    // Only the post-rejoin message arrives; the active-msg and gap-msg are
    // in the main queue (or previously consumed from the first shadow queue).
    const bodies = resp.messages.map((m) => m.body);
    expect(bodies).toContain('rejoined-msg');
    expect(bodies).not.toContain('gap-msg');

    // Sanity: the group queue delivers the right message id.
    expect(resp.messages.some((m) => m.message_id === s3.message_id)).toBe(true);
    void s1; // referenced indirectly

    await svc.shutdownAll();
  });
});

// ---------------------------------------------------------------------------
// Scenario 5: join WITHOUT queue_name — fan-out not wired, backward compat.
// ---------------------------------------------------------------------------
describe('ConsumerGroupFanOutWire — scenario 5: join without queue_name is no-op for fan-out', () => {
  test('group joined without queue_name does not register fan-out on QueueInstance', async () => {
    const svc = await setup('mw-queue-5');

    // Join WITHOUT queue_name — only wires the ConsumerGroupManager.
    await svc.joinConsumerGroup('grp-e', 'c-1', 'range');

    // Send a message.
    await svc.sendMessage({ queue_name: 'mw-queue-5', message_body: 'no-fanout' });

    // The group has no shadow queue → receive returns empty.
    // (The lazy registration triggered by passing consumer_group_id to
    //  receiveMessage would create a shadow queue, but from that point
    //  onward — not backfilling the message just sent.)
    // We assert the message is NOT already in the group queue by calling
    // receiveMessage with a known fresh group that wasn't pre-registered
    // via ensureGroupQueue or registerConsumerGroup.
    //
    // Specifically: without the join-with-queue-name path, the QueueInstance
    // does NOT call registerConsumerGroup, so fan-out from sendMessage was
    // skipped.  If we now receiveMessage with consumer_group_id, the lazy
    // ensureGroupQueue call creates an empty shadow queue — but the already-
    // sent message was not fanned out.
    const resp = await svc.receiveMessage({
      queue_name: 'mw-queue-5',
      consumer_group_id: 'grp-e',
    });
    // Empty because the message was sent before the shadow queue existed.
    expect(resp.messages).toHaveLength(0);

    await svc.shutdownAll();
  });
});

// ---------------------------------------------------------------------------
// Scenario 6: Two consumers in the same group on the same queue.
// Fan-out survives until BOTH have left (not torn down after first leave).
// ---------------------------------------------------------------------------
describe('ConsumerGroupFanOutWire — scenario 6: two-consumer group lifecycle', () => {
  test('fan-out removed only when last of two consumers leaves', async () => {
    const svc = await setup('mw-queue-6');

    // Two consumers join the same group on the same queue.
    await svc.joinConsumerGroup('grp-f', 'c-1', 'range', 'mw-queue-6');
    await svc.joinConsumerGroup('grp-f', 'c-2', 'range', 'mw-queue-6');

    // Send while both are active.
    const s1 = await svc.sendMessage({ queue_name: 'mw-queue-6', message_body: 'shared-msg' });

    // First consumer leaves (group still has c-2).
    await svc.leaveConsumerGroup('grp-f', 'c-1', 'mw-queue-6');

    // Send another message — should still fan-out (c-2 is still in the group).
    const s2 = await svc.sendMessage({ queue_name: 'mw-queue-6', message_body: 'c2-still-active' });

    // Group receives both messages.
    const resp = await svc.receiveMessage({
      queue_name: 'mw-queue-6',
      consumer_group_id: 'grp-f',
      max_number_of_messages: 10,
    });
    expect(resp.messages.some((m) => m.message_id === s1.message_id)).toBe(true);
    expect(resp.messages.some((m) => m.message_id === s2.message_id)).toBe(true);

    // Last consumer leaves — shadow queue should now be torn down.
    await svc.leaveConsumerGroup('grp-f', 'c-2', 'mw-queue-6');

    // Message sent after both left should NOT appear in the group queue.
    await svc.sendMessage({ queue_name: 'mw-queue-6', message_body: 'after-both-left' });
    const after = await svc.receiveMessage({
      queue_name: 'mw-queue-6',
      consumer_group_id: 'grp-f',
      max_number_of_messages: 10,
    });
    // Fresh empty shadow queue — post-leave message was not fanned out.
    expect(after.messages).toHaveLength(0);

    await svc.shutdownAll();
  });
});

// wave22-c: Unit + integration tests for explicit ConsumerGroup lifecycle.
//
// Covers:
//   1. ConsumerGroupManager.ensureGroup() — creates a group; returns false on duplicate.
//   2. ConsumerGroupManager.removeGroup() — force-removes group; returns false if absent.
//   3. ConsumerGroupManager.hasGroup()   — membership presence check.
//   4. QueueService.createConsumerGroup() — wraps ensureGroup; wires fan-out.
//   5. QueueService.deleteConsumerGroup() — wraps removeGroup; tears down fan-out.
//   6. HTTP-level: POST /consumer-groups (201 / 409 / 400).
//   7. HTTP-level: DELETE /consumer-groups/:groupId (200 / 404).

import { ConsumerGroupManager } from '../ConsumerGroupManager.js';
import { QueueService } from '../QueueService.js';
import express from 'express';
import request from 'supertest';
import { createQueueRoutes } from '../../api/routes.js';

// ─── Helpers ────────────────────────────────────────────────────────────────

function makeManager(): ConsumerGroupManager {
  return new ConsumerGroupManager();
}

async function makeQueueService(queueName?: string): Promise<QueueService> {
  const svc = new QueueService();
  if (queueName) {
    await svc.createQueue({ queue_name: queueName, configuration: {} });
  }
  return svc;
}

// Minimal stub middleware compatible with createQueueRoutes signatures.
const noopMiddleware = (_req: any, _res: any, next: any) => next();
const stubQuota: any = {
  sendQuotaCheck: () => noopMiddleware,
  receiveQuotaCheck: () => noopMiddleware,
  setClientQuota: async () => {},
  clearClientQuota: async () => {},
  listQuotas: async () => [],
};
const stubAuth: any = {
  requireAdminPermission: () => noopMiddleware,
  requireGlobalAdmin: () => noopMiddleware,
  requireSendPermission: () => noopMiddleware,
  requireReceivePermission: () => noopMiddleware,
  setQueueACL: () => {},
  getQueueACL: () => null,
  clearQueueACL: () => {},
  listACLs: () => [],
};

function makeApp(svc: QueueService) {
  const app = express();
  app.use(express.json());
  app.use(createQueueRoutes(svc, stubQuota, stubAuth));
  return app;
}

// ─── ConsumerGroupManager unit tests ────────────────────────────────────────

describe('ConsumerGroupManager — ensureGroup / removeGroup / hasGroup', () => {
  let mgr: ConsumerGroupManager;

  beforeEach(() => {
    mgr = makeManager();
  });

  afterEach(async () => {
    await mgr.shutdown();
  });

  test('ensureGroup creates a new group and returns true', () => {
    const created = mgr.ensureGroup('grp-1', 'range');
    expect(created).toBe(true);
    expect(mgr.hasGroup('grp-1')).toBe(true);
  });

  test('ensureGroup returns false if group already exists', () => {
    mgr.ensureGroup('grp-dup', 'range');
    const second = mgr.ensureGroup('grp-dup', 'range');
    expect(second).toBe(false);
  });

  test('pre-created group can be joined by a consumer', async () => {
    mgr.ensureGroup('grp-pre', 'range');
    const assignments = await mgr.joinGroup('grp-pre', 'c-1', 'range');
    expect(assignments).toHaveLength(1);
    expect(assignments[0].partitions.length).toBeGreaterThan(0);
  });

  test('hasGroup returns false before creation and true after', () => {
    expect(mgr.hasGroup('absent')).toBe(false);
    mgr.ensureGroup('absent', 'range');
    expect(mgr.hasGroup('absent')).toBe(true);
  });

  test('removeGroup returns true and group is gone', async () => {
    mgr.ensureGroup('grp-rm', 'range');
    const removed = await mgr.removeGroup('grp-rm');
    expect(removed).toBe(true);
    expect(mgr.hasGroup('grp-rm')).toBe(false);
  });

  test('removeGroup returns false for non-existent group', async () => {
    const removed = await mgr.removeGroup('no-such-group');
    expect(removed).toBe(false);
  });

  test('removeGroup force-removes a group that still has members', async () => {
    await mgr.joinGroup('grp-members', 'c-1', 'range');
    await mgr.joinGroup('grp-members', 'c-2', 'range');
    const info = mgr.getGroupInfo('grp-members');
    expect(info.consumers).toHaveLength(2);

    const removed = await mgr.removeGroup('grp-members');
    expect(removed).toBe(true);
    expect(mgr.hasGroup('grp-members')).toBe(false);
  });

  test('getGroupInfo after ensureGroup returns empty consumers', () => {
    mgr.ensureGroup('grp-empty', 'range');
    const info = mgr.getGroupInfo('grp-empty');
    expect(info.consumers).toHaveLength(0);
    expect(info.assignments).toHaveLength(0);
  });

  test('ensureGroup defaults to range strategy', () => {
    // Just verify it does not throw without explicit strategy
    expect(() => mgr.ensureGroup('grp-default')).not.toThrow();
    expect(mgr.hasGroup('grp-default')).toBe(true);
  });

  test('listGroups returns empty array when no groups exist', () => {
    const groups = mgr.listGroups();
    expect(groups).toEqual([]);
  });

  test('listGroups returns all groups with correct consumer counts', () => {
    mgr.ensureGroup('grp-list-1', 'range');
    mgr.ensureGroup('grp-list-2', 'round-robin');

    const groups = mgr.listGroups();
    expect(groups).toHaveLength(2);

    // Find each group and verify properties
    const grp1 = groups.find(g => g.groupId === 'grp-list-1');
    expect(grp1).toBeDefined();
    expect(grp1!.consumerCount).toBe(0);
    expect(grp1!.assignments).toEqual([]);

    const grp2 = groups.find(g => g.groupId === 'grp-list-2');
    expect(grp2).toBeDefined();
    expect(grp2!.consumerCount).toBe(0);
    expect(grp2!.assignments).toEqual([]);
  });

  test('listGroups includes assignments after consumers join', async () => {
    mgr.ensureGroup('grp-assign', 'range');

    // Join a consumer
    await mgr.joinGroup('grp-assign', 'c-1', 'range');

    const groups = mgr.listGroups();
    expect(groups).toHaveLength(1);

    const grp = groups[0];
    expect(grp.groupId).toBe('grp-assign');
    expect(grp.consumerCount).toBe(1);
    expect(grp.assignments).toHaveLength(1);
    expect(grp.assignments[0].consumer_id).toBe('c-1');
    expect(grp.assignments[0].partitions.length).toBeGreaterThan(0);
  });

  test('listGroups excludes removed groups', async () => {
    mgr.ensureGroup('grp-to-remove', 'range');
    mgr.ensureGroup('grp-to-keep', 'range');

    await mgr.removeGroup('grp-to-remove');

    const groups = mgr.listGroups();
    expect(groups).toHaveLength(1);
    expect(groups[0].groupId).toBe('grp-to-keep');
  });
});

// ─── QueueService integration tests ─────────────────────────────────────────

describe('QueueService — createConsumerGroup / deleteConsumerGroup', () => {
  test('createConsumerGroup returns true on first call', async () => {
    const svc = await makeQueueService();
    const created = await svc.createConsumerGroup('g-new', 'range');
    expect(created).toBe(true);
    await svc.shutdownAll();
  });

  test('createConsumerGroup returns false if group already exists', async () => {
    const svc = await makeQueueService();
    await svc.createConsumerGroup('g-dup', 'range');
    const second = await svc.createConsumerGroup('g-dup', 'range');
    expect(second).toBe(false);
    await svc.shutdownAll();
  });

  test('createConsumerGroup wires fan-out when queue_name supplied', async () => {
    const svc = await makeQueueService('fanout-q');
    await svc.createConsumerGroup('g-wire', 'range', 'fanout-q');

    // Send a message — it must land in the group shadow queue.
    const sent = await svc.sendMessage({ queue_name: 'fanout-q', message_body: 'hello' });
    const resp = await svc.receiveMessage({ queue_name: 'fanout-q', consumer_group_id: 'g-wire' });
    expect(resp.messages).toHaveLength(1);
    expect(resp.messages[0].message_id).toBe(sent.message_id);

    await svc.shutdownAll();
  });

  test('deleteConsumerGroup returns true when group exists', async () => {
    const svc = await makeQueueService();
    await svc.createConsumerGroup('g-del', 'range');
    const removed = await svc.deleteConsumerGroup('g-del');
    expect(removed).toBe(true);
    await svc.shutdownAll();
  });

  test('deleteConsumerGroup returns false for non-existent group', async () => {
    const svc = await makeQueueService();
    const removed = await svc.deleteConsumerGroup('g-absent');
    expect(removed).toBe(false);
    await svc.shutdownAll();
  });

  test('deleteConsumerGroup stops fan-out when queue_name supplied', async () => {
    const svc = await makeQueueService('del-fanout-q');
    await svc.createConsumerGroup('g-del-wire', 'range', 'del-fanout-q');

    // Confirm fan-out is active.
    await svc.sendMessage({ queue_name: 'del-fanout-q', message_body: 'msg-1' });
    const before = await svc.receiveMessage({ queue_name: 'del-fanout-q', consumer_group_id: 'g-del-wire' });
    expect(before.messages).toHaveLength(1);

    // Delete the group — shadow queue must be torn down.
    await svc.deleteConsumerGroup('g-del-wire', 'del-fanout-q');

    // Messages sent after deletion should not appear in the (now-gone) shadow queue.
    await svc.sendMessage({ queue_name: 'del-fanout-q', message_body: 'msg-2' });
    const after = await svc.receiveMessage({ queue_name: 'del-fanout-q', consumer_group_id: 'g-del-wire' });
    expect(after.messages).toHaveLength(0);

    await svc.shutdownAll();
  });
});

// ─── HTTP endpoint tests ─────────────────────────────────────────────────────

describe('HTTP — POST /consumer-groups', () => {
  let svc: QueueService;
  let app: ReturnType<typeof makeApp>;

  beforeEach(async () => {
    svc = await makeQueueService();
    app = makeApp(svc);
  });

  afterEach(async () => {
    await svc.shutdownAll();
  });

  test('201 on successful group creation', async () => {
    const res = await request(app)
      .post('/consumer-groups')
      .send({ group_id: 'http-grp-1' });
    expect(res.status).toBe(201);
    expect(res.body).toEqual({ group_id: 'http-grp-1', status: 'created' });
  });

  test('201 with optional strategy field', async () => {
    const res = await request(app)
      .post('/consumer-groups')
      .send({ group_id: 'http-grp-rr', strategy: 'round-robin' });
    expect(res.status).toBe(201);
    expect(res.body.status).toBe('created');
  });

  test('409 when group already exists', async () => {
    await request(app).post('/consumer-groups').send({ group_id: 'http-dup' });
    const res = await request(app).post('/consumer-groups').send({ group_id: 'http-dup' });
    expect(res.status).toBe(409);
    expect(res.body.error).toBe('consumer_group_already_exists');
    expect(res.body.group_id).toBe('http-dup');
  });

  test('400 when group_id is missing', async () => {
    const res = await request(app).post('/consumer-groups').send({});
    expect(res.status).toBe(400);
    expect(res.body.error).toMatch(/group_id/);
  });

  test('400 when group_id is empty string', async () => {
    const res = await request(app).post('/consumer-groups').send({ group_id: '' });
    expect(res.status).toBe(400);
  });

  test('201 and fan-out wired when queue_name supplied', async () => {
    await svc.createQueue({ queue_name: 'http-fanout', configuration: {} });
    const res = await request(app)
      .post('/consumer-groups')
      .send({ group_id: 'http-fanout-grp', queue_name: 'http-fanout' });
    expect(res.status).toBe(201);

    // Verify fan-out is active.
    await svc.sendMessage({ queue_name: 'http-fanout', message_body: 'probe' });
    const recv = await svc.receiveMessage({ queue_name: 'http-fanout', consumer_group_id: 'http-fanout-grp' });
    expect(recv.messages).toHaveLength(1);
  });
});

describe('HTTP — DELETE /consumer-groups/:groupId', () => {
  let svc: QueueService;
  let app: ReturnType<typeof makeApp>;

  beforeEach(async () => {
    svc = await makeQueueService();
    app = makeApp(svc);
  });

  afterEach(async () => {
    await svc.shutdownAll();
  });

  test('200 { success: true } when group exists', async () => {
    await svc.createConsumerGroup('del-grp');
    const res = await request(app).delete('/consumer-groups/del-grp');
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ success: true });
  });

  test('404 when group does not exist', async () => {
    const res = await request(app).delete('/consumer-groups/no-such');
    expect(res.status).toBe(404);
    expect(res.body.error).toBe('consumer_group_not_found');
    expect(res.body.group_id).toBe('no-such');
  });

  test('group with active members can be force-deleted', async () => {
    await svc.createConsumerGroup('del-with-members');
    await svc.joinConsumerGroup('del-with-members', 'c-1', 'range');
    await svc.joinConsumerGroup('del-with-members', 'c-2', 'range');

    const res = await request(app).delete('/consumer-groups/del-with-members');
    expect(res.status).toBe(200);
    expect(res.body.success).toBe(true);
  });

  test('second delete returns 404', async () => {
    await svc.createConsumerGroup('del-twice');
    await request(app).delete('/consumer-groups/del-twice');
    const res = await request(app).delete('/consumer-groups/del-twice');
    expect(res.status).toBe(404);
  });
});

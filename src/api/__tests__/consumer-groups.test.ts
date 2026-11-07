// HTTP route tests for consumer-groups endpoints (hub#1248)
//
// Covers:
//   1. GET /consumer-groups - lists all consumer groups.

import { QueueService } from '../../services/QueueService.js';
import express from 'express';
import request from 'supertest';
import { createQueueRoutes } from '../../api/routes.js';
import { consumerGroupManager } from '../../services/ConsumerGroupManager.js';

// ─── Helpers ────────────────────────────────────────────────────────────────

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

// ─── HTTP endpoint tests ─────────────────────────────────────────────────────

describe('HTTP — GET /consumer-groups', () => {
  let svc: QueueService;
  let app: ReturnType<typeof makeApp>;

  beforeEach(async () => {
    svc = await makeQueueService();
    app = makeApp(svc);
  });

  afterEach(async () => {
    await svc.shutdownAll();
  });

  test('200 with empty groups array when no groups exist', async () => {
    const res = await request(app).get('/consumer-groups');
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ groups: [] });
  });

  test('200 with list of groups and their consumer counts', async () => {
    // Create some groups
    await svc.createConsumerGroup('http-list-grp-1', 'range');
    await svc.createConsumerGroup('http-list-grp-2', 'round-robin');

    const res = await request(app).get('/consumer-groups');
    expect(res.status).toBe(200);
    expect(res.body.groups).toHaveLength(2);

    // Verify each group has required fields
    for (const group of res.body.groups) {
      expect(group).toHaveProperty('groupId');
      expect(group).toHaveProperty('consumerCount');
      expect(group).toHaveProperty('assignments');
      expect(typeof group.groupId).toBe('string');
      expect(typeof group.consumerCount).toBe('number');
      expect(Array.isArray(group.assignments)).toBe(true);
    }
  });

  test('200 includes assignments for groups with members', async () => {
    await svc.createConsumerGroup('http-list-members', 'range');
    await svc.joinConsumerGroup('http-list-members', 'c-1', 'range');
    await svc.joinConsumerGroup('http-list-members', 'c-2', 'range');

    const res = await request(app).get('/consumer-groups');
    expect(res.status).toBe(200);

    const grp = res.body.groups.find((g: any) => g.groupId === 'http-list-members');
    expect(grp).toBeDefined();
    expect(grp.consumerCount).toBe(2);
    expect(grp.assignments).toHaveLength(2);

    // Verify assignment structure
    for (const assignment of grp.assignments) {
      expect(assignment).toHaveProperty('consumer_id');
      expect(assignment).toHaveProperty('partitions');
      expect(Array.isArray(assignment.partitions)).toBe(true);
    }
  });

  test('200 updates consumer count after join', async () => {
    await svc.createConsumerGroup('http-count-grp', 'range');

    // Initially empty
    let res = await request(app).get('/consumer-groups');
    const initial = res.body.groups.find((g: any) => g.groupId === 'http-count-grp');
    expect(initial.consumerCount).toBe(0);

    // Join a consumer
    await svc.joinConsumerGroup('http-count-grp', 'c-1', 'range');

    // Count should update
    res = await request(app).get('/consumer-groups');
    const updated = res.body.groups.find((g: any) => g.groupId === 'http-count-grp');
    expect(updated.consumerCount).toBe(1);
  });

  test('200 excludes deleted groups', async () => {
    await svc.createConsumerGroup('http-delete-grp', 'range');
    await svc.createConsumerGroup('http-keep-grp', 'range');

    await svc.deleteConsumerGroup('http-delete-grp');

    const res = await request(app).get('/consumer-groups');
    expect(res.status).toBe(200);
    const groupIds = res.body.groups.map((g: any) => g.groupId);
    expect(groupIds).not.toContain('http-delete-grp');
    expect(groupIds).toContain('http-keep-grp');
  });

  test('200 with empty assignments for groups with no members', async () => {
    await svc.createConsumerGroup('http-empty-assign', 'range');

    const res = await request(app).get('/consumer-groups');
    expect(res.status).toBe(200);

    const grp = res.body.groups.find((g: any) => g.groupId === 'http-empty-assign');
    expect(grp).toBeDefined();
    expect(grp.consumerCount).toBe(0);
    expect(grp.assignments).toEqual([]);
  });
});

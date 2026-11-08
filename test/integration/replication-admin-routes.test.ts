// hub#1011 — admin/replication/* control-plane integration tests.
//
// Covers the route surface specified in `.planning/ROADMAP.md`:
//   - POST /api/v1/admin/replication/start
//   - POST /api/v1/admin/replication/stop
//   - GET  /api/v1/admin/replication/status
//
// Including:
//   - 400 on missing / malformed body (no source_cluster_id, etc.)
//   - 400 on unknown pair
//   - 409 on double-start
//   - audit log emission for start + stop (P5.4 producer pattern)
//   - status returns all pairs when unfiltered; filtered by query
//
// The map of services is populated by parsing REPLICATION_PAIRS at
// `loadConfig()` time, so we set the env var before constructing the
// app.

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import { auditLog } from '../../src/services/AuditLog.js';
import type { Application } from 'express';

const PAIRS_JSON = JSON.stringify([
  {
    source_cluster_id: 'us-east-1',
    target_cluster_id: 'us-west-2',
    target_base_url: 'http://west.example:3000',
    queues: ['orders'],
    policy: { name: 'async' },
  },
  {
    source_cluster_id: 'us-east-1',
    target_cluster_id: 'eu-west-1',
    target_base_url: 'http://eu.example:3000',
    queues: ['inventory'],
  },
]);

async function flushAudit(): Promise<void> {
  await auditLog.flush();
  await new Promise<void>((resolve) => setImmediate(resolve));
}

async function getAuditEntries(app: Application) {
  const res = await request(app).get('/api/v1/admin/audit?limit=200').expect(200);
  return res.body.entries as Array<{
    operation: string;
    target_resource: string;
    client_id: string;
    new_value?: unknown;
    old_value?: unknown;
  }>;
}

describe('hub#1011 — cross-DC admin/replication routes', () => {
  let app: Application;
  let queueService: QueueService;
  let prevPairsEnv: string | undefined;

  beforeEach(async () => {
    prevPairsEnv = process.env.REPLICATION_PAIRS;
    process.env.REPLICATION_PAIRS = PAIRS_JSON;
    await auditLog.clear();
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  afterEach(async () => {
    if (prevPairsEnv === undefined) {
      delete process.env.REPLICATION_PAIRS;
    } else {
      process.env.REPLICATION_PAIRS = prevPairsEnv;
    }
    // Stop any running services on this app to keep timers clean.
    const services = app.locals.replicationServices as
      | Map<string, { stopReplication: () => Promise<unknown> }>
      | undefined;
    if (services) {
      await Promise.all(
        Array.from(services.values()).map((svc) => svc.stopReplication()),
      );
    }
    await queueService.shutdown(2000);
  });

  // -------------------------------------------------------------------------
  // GET /admin/replication/status
  // -------------------------------------------------------------------------

  it('GET /admin/replication/status returns all configured pairs', async () => {
    const res = await request(app)
      .get('/api/v1/admin/replication/status')
      .expect(200);
    expect(res.body.pairs).toHaveLength(2);
    const keys = res.body.pairs.map(
      (p: { source_cluster_id: string; target_cluster_id: string }) =>
        `${p.source_cluster_id}:${p.target_cluster_id}`,
    );
    expect(keys.sort()).toEqual(['us-east-1:eu-west-1', 'us-east-1:us-west-2']);
    res.body.pairs.forEach((p: { active: boolean }) => expect(p.active).toBe(false));
  });

  it('GET /admin/replication/status filters by source/target query', async () => {
    const res = await request(app)
      .get('/api/v1/admin/replication/status')
      .query({ source_cluster_id: 'us-east-1', target_cluster_id: 'us-west-2' })
      .expect(200);
    expect(res.body.pairs).toHaveLength(1);
    expect(res.body.pairs[0].target_cluster_id).toBe('us-west-2');
  });

  it('GET /admin/replication/status 400 when only one query param is given', async () => {
    await request(app)
      .get('/api/v1/admin/replication/status')
      .query({ source_cluster_id: 'us-east-1' })
      .expect(400);
  });

  it('GET /admin/replication/status 400 on unknown pair query', async () => {
    await request(app)
      .get('/api/v1/admin/replication/status')
      .query({ source_cluster_id: 'us-east-1', target_cluster_id: 'unknown' })
      .expect(400);
  });

  // -------------------------------------------------------------------------
  // POST /admin/replication/start
  // -------------------------------------------------------------------------

  it('POST /admin/replication/start 400 on missing source_cluster_id', async () => {
    await request(app)
      .post('/api/v1/admin/replication/start')
      .send({ target_cluster_id: 'us-west-2' })
      .expect(400);
  });

  it('POST /admin/replication/start 400 on unknown pair', async () => {
    const res = await request(app)
      .post('/api/v1/admin/replication/start')
      .send({ source_cluster_id: 'us-east-1', target_cluster_id: 'nope' })
      .expect(400);
    expect(res.body.error).toMatch(/Unknown replication pair: us-east-1:nope/);
  });

  it('POST /admin/replication/start activates the pair and emits audit', async () => {
    const res = await request(app)
      .post('/api/v1/admin/replication/start')
      .set('X-Client-ID', 'op-alice')
      .send({ source_cluster_id: 'us-east-1', target_cluster_id: 'us-west-2' })
      .expect(200);
    expect(res.body.active).toBe(true);
    expect(res.body.queues).toEqual(['orders']);

    await flushAudit();
    const entries = await getAuditEntries(app);
    const entry = entries.find((e) => e.operation === 'replication.start');
    expect(entry).toBeDefined();
    expect(entry!.target_resource).toBe('pair=us-east-1:us-west-2');
    expect(entry!.client_id).toBe('op-alice');
    expect(entry!.new_value).toMatchObject({ queues: ['orders'] });
  });

  it('POST /admin/replication/start twice returns 409', async () => {
    await request(app)
      .post('/api/v1/admin/replication/start')
      .send({ source_cluster_id: 'us-east-1', target_cluster_id: 'us-west-2' })
      .expect(200);
    const res = await request(app)
      .post('/api/v1/admin/replication/start')
      .send({ source_cluster_id: 'us-east-1', target_cluster_id: 'us-west-2' })
      .expect(409);
    expect(res.body.error).toMatch(/already running/);
  });

  // -------------------------------------------------------------------------
  // POST /admin/replication/stop
  // -------------------------------------------------------------------------

  it('POST /admin/replication/stop deactivates a running pair and emits audit', async () => {
    await request(app)
      .post('/api/v1/admin/replication/start')
      .send({ source_cluster_id: 'us-east-1', target_cluster_id: 'us-west-2' })
      .expect(200);

    const res = await request(app)
      .post('/api/v1/admin/replication/stop')
      .set('X-Client-ID', 'op-bob')
      .send({ source_cluster_id: 'us-east-1', target_cluster_id: 'us-west-2' })
      .expect(200);
    expect(res.body.active).toBe(false);

    await flushAudit();
    const entries = await getAuditEntries(app);
    const startEntries = entries.filter((e) => e.operation === 'replication.start');
    const stopEntries = entries.filter((e) => e.operation === 'replication.stop');
    expect(startEntries).toHaveLength(1);
    expect(stopEntries).toHaveLength(1);
    expect(stopEntries[0].target_resource).toBe('pair=us-east-1:us-west-2');
    expect(stopEntries[0].client_id).toBe('op-bob');
  });

  it('POST /admin/replication/stop is idempotent (no audit when not active)', async () => {
    // Stop a never-started pair.
    await request(app)
      .post('/api/v1/admin/replication/stop')
      .send({ source_cluster_id: 'us-east-1', target_cluster_id: 'us-west-2' })
      .expect(200);
    await flushAudit();
    const entries = await getAuditEntries(app);
    // No stop entry because the pair was not active.
    expect(entries.filter((e) => e.operation === 'replication.stop')).toHaveLength(0);
  });

  it('POST /admin/replication/stop 400 on unknown pair', async () => {
    await request(app)
      .post('/api/v1/admin/replication/stop')
      .send({ source_cluster_id: 'us-east-1', target_cluster_id: 'nope' })
      .expect(400);
  });
});

describe('hub#1011 — empty REPLICATION_PAIRS', () => {
  let app: Application;
  let queueService: QueueService;
  let prevPairsEnv: string | undefined;

  beforeEach(async () => {
    prevPairsEnv = process.env.REPLICATION_PAIRS;
    delete process.env.REPLICATION_PAIRS;
    await auditLog.clear();
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  afterEach(async () => {
    if (prevPairsEnv === undefined) {
      delete process.env.REPLICATION_PAIRS;
    } else {
      process.env.REPLICATION_PAIRS = prevPairsEnv;
    }
    await queueService.shutdown(2000);
  });

  it('GET status returns an empty pair list', async () => {
    const res = await request(app)
      .get('/api/v1/admin/replication/status')
      .expect(200);
    expect(res.body.pairs).toEqual([]);
  });

  it('POST start 400 when no pairs are configured', async () => {
    await request(app)
      .post('/api/v1/admin/replication/start')
      .send({ source_cluster_id: 'us-east-1', target_cluster_id: 'us-west-2' })
      .expect(400);
  });
});

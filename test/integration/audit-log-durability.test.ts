// P5.4 integration — admin routes emit audit entries that persist via
// the AuditStore and are readable through `GET /admin/audit`.
//
// The default in-memory backing is exercised here. A separate test
// (src/storage/__tests__/DdbAuditStore.test.ts when ddb-local is up)
// covers the durable path; this one validates the producer + read
// surface end-to-end.

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import { auditLog } from '../../src/services/AuditLog.js';
import type { Application } from 'express';

describe('P5.4 — audit log producers + read endpoint', () => {
  let app: Application;
  let queueService: QueueService;

  beforeEach(async () => {
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
    await auditLog.clear();
  });

  afterEach(async () => {
    await queueService.shutdown(2000);
  });

  it('PUT /admin/quotas/:clientId writes a quota:set audit entry', async () => {
    await request(app)
      .put('/api/v1/admin/quotas/audit-A')
      .set('X-Client-ID', 'admin-1')
      .send({ produceMsgsPerSec: 3 })
      .expect(200);

    // log() is fire-and-forget; settle the microtask queue before reading.
    await auditLog.flush();
    await new Promise((r) => setImmediate(r));

    const res = await request(app).get('/api/v1/admin/audit').expect(200);
    expect(res.body.entries).toHaveLength(1);
    const entry = res.body.entries[0];
    expect(entry.operation).toBe('quota:set');
    expect(entry.target_resource).toBe('client_id=audit-A');
    expect(entry.client_id).toBe('admin-1');
    expect(entry.new_value).toEqual({ produceMsgsPerSec: 3 });
    expect(entry.old_value).toBeUndefined();
    expect(entry.timestamp).toMatch(/^\d{4}-\d{2}-\d{2}T/);
  });

  it('captures prior limits on update', async () => {
    await request(app)
      .put('/api/v1/admin/quotas/audit-B')
      .send({ produceMsgsPerSec: 1 })
      .expect(200);
    await request(app)
      .put('/api/v1/admin/quotas/audit-B')
      .send({ produceMsgsPerSec: 9 })
      .expect(200);

    await auditLog.flush();
    await new Promise((r) => setImmediate(r));

    const res = await request(app).get('/api/v1/admin/audit').expect(200);
    // Newest-first ordering.
    expect(res.body.entries[0].old_value).toEqual({ produceMsgsPerSec: 1 });
    expect(res.body.entries[0].new_value).toEqual({ produceMsgsPerSec: 9 });
    expect(res.body.entries[1].new_value).toEqual({ produceMsgsPerSec: 1 });
  });

  it('DELETE /admin/quotas/:clientId writes a quota:clear audit entry', async () => {
    await request(app)
      .put('/api/v1/admin/quotas/audit-C')
      .send({ produceMsgsPerSec: 2 })
      .expect(200);
    await request(app).delete('/api/v1/admin/quotas/audit-C').expect(200);

    await auditLog.flush();
    await new Promise((r) => setImmediate(r));

    const res = await request(app).get('/api/v1/admin/audit').expect(200);
    expect(res.body.entries[0].operation).toBe('quota:clear');
    expect(res.body.entries[0].target_resource).toBe('client_id=audit-C');
    expect(res.body.entries[0].old_value).toEqual({ produceMsgsPerSec: 2 });
  });

  it('respects limit + offset query params on read', async () => {
    for (let i = 0; i < 5; i++) {
      await request(app)
        .put(`/api/v1/admin/quotas/page-${i}`)
        .send({ produceMsgsPerSec: i + 1 })
        .expect(200);
    }
    await auditLog.flush();
    await new Promise((r) => setImmediate(r));

    const first = await request(app)
      .get('/api/v1/admin/audit?limit=2')
      .expect(200);
    expect(first.body.entries).toHaveLength(2);
    expect(first.body.entries[0].target_resource).toBe('client_id=page-4');

    const next = await request(app)
      .get('/api/v1/admin/audit?limit=2&offset=2')
      .expect(200);
    expect(next.body.entries).toHaveLength(2);
    expect(next.body.entries[0].target_resource).toBe('client_id=page-2');
  });
});

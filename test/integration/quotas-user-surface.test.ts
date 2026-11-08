// P5.1 integration — operator-facing quota surface.
//
// Covers:
//   - PUT /admin/quotas/:clientId         create/update
//   - GET /admin/quotas                   list
//   - GET /admin/quotas/:clientId         single fetch (new in P5.1)
//   - DELETE /admin/quotas/:clientId      clear
//   - Throttle metric mq_quota_throttled_total{client_id,direction}
//     surfaces at /metrics when a client exceeds quota.

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import type { Application } from 'express';
import { createServer, type Server } from 'node:http';

describe('P5.1 — quotas user-facing surface', () => {
  let app: Application;
  let queueService: QueueService;
  let server: Server;

  beforeEach(async () => {
    queueService = new QueueService();
    // Enable quotas so the throttle metric path is exercised.
    process.env.QUOTA_ENABLED = 'true';
    app = createApp(queueService, { insecure: true });
    // Keep requests on an explicitly owned loopback listener and close its
    // connections between cases rather than relying on implicit wildcard binds.
    server = createServer(app);
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  });

  afterEach(async () => {
    delete process.env.QUOTA_ENABLED;
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
    await queueService.shutdown(2000);
  });

  it('PUT then GET round-trip for a single client', async () => {
    await request(server)
      .put('/api/v1/admin/quotas/client-A')
      .send({ produceMsgsPerSec: 5, consumeMsgsPerSec: 5 })
      .expect(200);

    const res = await request(server)
      .get('/api/v1/admin/quotas/client-A')
      .expect(200);
    expect(res.body.client_id).toBe('client-A');
    expect(res.body.limits.produceMsgsPerSec).toBe(5);
    expect(res.body.limits.consumeMsgsPerSec).toBe(5);
    // Usage snapshot present.
    expect(res.body.usage).toBeDefined();
  });

  it('GET /admin/quotas/:clientId returns 404 when no quota set', async () => {
    const res = await request(server)
      .get('/api/v1/admin/quotas/unknown-client')
      .expect(404);
    expect(res.body.error).toMatch(/unknown-client/);
  });

  it('list includes configured client', async () => {
    await request(server)
      .put('/api/v1/admin/quotas/client-list')
      .send({ produceMsgsPerSec: 3 })
      .expect(200);

    const res = await request(server).get('/api/v1/admin/quotas').expect(200);
    // listQuotas returns an array of QuotaRow.
    const rows = Array.isArray(res.body.quotas)
      ? res.body.quotas
      : Object.values(res.body.quotas);
    const found = rows.find(
      (r: { identity?: string; client_id?: string }) =>
        r.identity === 'client-list' || r.client_id === 'client-list',
    );
    expect(found).toBeDefined();
  });

  it('DELETE clears the quota; subsequent GET returns 404', async () => {
    await request(server)
      .put('/api/v1/admin/quotas/client-del')
      .send({ produceMsgsPerSec: 1 })
      .expect(200);
    await request(server).delete('/api/v1/admin/quotas/client-del').expect(200);
    await request(server).get('/api/v1/admin/quotas/client-del').expect(404);
  });

  it('mq_quota_throttled_total counter rises when a client exceeds produce quota', async () => {
    // Tight quota: 1 msg/sec, no burst.
    await request(server)
      .put('/api/v1/admin/quotas/client-throttle')
      .send({ produceMsgsPerSec: 1, produceBurst: 1 })
      .expect(200);

    await queueService.createQueue({
      queue_name: 'q-quota',
      configuration: {},
    });

    // First send burns the one bucket token. Second hits 429.
    await request(server)
      .post('/api/v1/queues/q-quota/messages')
      .set('X-Client-ID', 'client-throttle')
      .send({ message_body: 'a' })
      .expect(201);
    await request(server)
      .post('/api/v1/queues/q-quota/messages')
      .set('X-Client-ID', 'client-throttle')
      .send({ message_body: 'b' })
      .expect(429);

    const metrics = await request(server).get('/metrics').expect(200);
    expect(metrics.text).toMatch(/# TYPE mq_quota_throttled_total counter/);
    expect(metrics.text).toMatch(
      /mq_quota_throttled_total\{client_id="client-throttle",direction="produce"\} 1/,
    );
  });
});

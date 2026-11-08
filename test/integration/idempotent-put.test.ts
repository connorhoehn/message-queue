// test/integration/idempotent-put.test.ts
//
// Phase 4.1 — PUT /api/v1/queues/{name} idempotent semantics.
// Exercises the three response codes:
//   201 — queue did not exist; created with the requested config.
//   200 — queue existed with matching config (no change).
//   409 — queue existed with differing config; body lists conflicts.

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import type { Express } from 'express';

describe('PUT /api/v1/queues/:name (Phase 4.1)', () => {
  let queueService: QueueService;
  let app: Express;

  beforeEach(() => {
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true }) as unknown as Express;
  });

  test('returns 201 when queue does not exist', async () => {
    const res = await request(app)
      .put('/api/v1/queues/idem-q1')
      .send({ configuration: { message_retention_period_seconds: 86_400 } })
      .expect(201);
    expect(res.body.status).toBe('created');
    expect(res.body.queue_url).toBe('/queues/idem-q1');
    expect(res.body.queue_arn).toBe('arn:message-queue:queue:idem-q1');
  });

  test('returns 200 noop when queue exists with matching config', async () => {
    await request(app)
      .put('/api/v1/queues/idem-q2')
      .send({ configuration: { message_retention_period_seconds: 86_400, fifo_queue: true } })
      .expect(201);

    const res = await request(app)
      .put('/api/v1/queues/idem-q2')
      .send({ configuration: { message_retention_period_seconds: 86_400, fifo_queue: true } })
      .expect(200);
    expect(res.body.status).toBe('noop');
    expect(res.body.queue_url).toBe('/queues/idem-q2');
  });

  test('returns 200 noop when caller omits fields that match defaults', async () => {
    // Create with explicit field; second call omits it. Should noop because
    // the existing config still has the same value.
    await request(app)
      .put('/api/v1/queues/idem-q3')
      .send({ configuration: { message_retention_period_seconds: 345_600 } })
      .expect(201);
    const res = await request(app)
      .put('/api/v1/queues/idem-q3')
      .send({ configuration: {} })
      .expect(200);
    expect(res.body.status).toBe('noop');
  });

  test('returns 409 with conflicts list when config differs', async () => {
    await request(app)
      .put('/api/v1/queues/idem-q4')
      .send({ configuration: { message_retention_period_seconds: 86_400, fifo_queue: false } })
      .expect(201);

    const res = await request(app)
      .put('/api/v1/queues/idem-q4')
      .send({ configuration: { message_retention_period_seconds: 172_800, fifo_queue: true } })
      .expect(409);
    expect(res.body.status).toBe('conflict');
    expect(res.body.error).toBe('configuration_conflict');
    const fields = res.body.conflicts.map((c: { field: string }) => c.field).sort();
    expect(fields).toEqual(['fifo_queue', 'message_retention_period_seconds']);
    const retention = res.body.conflicts.find((c: { field: string }) => c.field === 'message_retention_period_seconds');
    expect(retention.current).toBe(86_400);
    expect(retention.requested).toBe(172_800);
  });

  test('url-path queue name takes precedence over body', async () => {
    const res = await request(app)
      .put('/api/v1/queues/url-wins')
      .send({ queue_name: 'body-loses', configuration: {} })
      .expect(201);
    expect(res.body.queue_url).toBe('/queues/url-wins');
    // Queue stored under url-path name; querying body name returns nothing.
    expect(queueService.getQueue('url-wins')).toBeDefined();
    expect(queueService.getQueue('body-loses')).toBeUndefined();
  });

  test('rejects invalid queue names with 400', async () => {
    await request(app)
      .put('/api/v1/queues/has spaces')
      .send({ configuration: {} })
      .expect(400);
  });

  test('redrive_policy mismatch lands in conflicts', async () => {
    // First create the DLQ + main queue.
    await request(app)
      .put('/api/v1/queues/idem-q5-dlq')
      .send({ configuration: {} })
      .expect(201);
    await request(app)
      .put('/api/v1/queues/idem-q5-main')
      .send({
        configuration: {
          redrive_policy: {
            dead_letter_target_arn: 'arn:message-queue:queue:idem-q5-dlq',
            max_receive_count: 3,
          },
        },
      })
      .expect(201);
    // Try to change max_receive_count: should 409.
    const res = await request(app)
      .put('/api/v1/queues/idem-q5-main')
      .send({
        configuration: {
          redrive_policy: {
            dead_letter_target_arn: 'arn:message-queue:queue:idem-q5-dlq',
            max_receive_count: 5,
          },
        },
      })
      .expect(409);
    const conflict = res.body.conflicts.find((c: { field: string }) => c.field === 'redrive_policy');
    expect(conflict).toBeDefined();
    expect(conflict.current.max_receive_count).toBe(3);
    expect(conflict.requested.max_receive_count).toBe(5);
  });
});

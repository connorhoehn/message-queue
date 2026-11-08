// P5.3 integration — backpressure 429 + Retry-After.
//
// Asserts the MQ-side contract that platform-api's outbox-drainer and
// event-catalog's DurableTransport will consume:
//   - sends below threshold succeed (201)
//   - sends at/above threshold are rejected with 429 + Retry-After
//   - the configured retry_after_seconds value is honored
//   - depth dropping back below threshold restores 201
//   - batch sends also enforce the gate
//   - mq_backpressure_emitted_total{queue=...} counter is exposed at
//     /metrics so operators can dashboard throttling activity

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import type { Application } from 'express';

describe('P5.3 — backpressure 429 + Retry-After', () => {
  let app: Application;
  let queueService: QueueService;

  beforeEach(() => {
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  afterEach(async () => {
    await queueService.shutdown(2000);
  });

  it('returns 201 when depth is below threshold', async () => {
    await queueService.createQueue({
      queue_name: 'bp-below',
      configuration: { backpressure_threshold: 10 },
    });

    const res = await request(app)
      .post('/api/v1/queues/bp-below/messages')
      .send({ message_body: 'first' })
      .expect(201);
    expect(res.body.message_id).toBeDefined();
  });

  it('returns 429 with Retry-After when depth meets threshold', async () => {
    await queueService.createQueue({
      queue_name: 'bp-trip',
      configuration: {
        backpressure_threshold: 2,
        backpressure_retry_after_seconds: 7,
      },
    });

    // Two sends succeed (depth 0 → 1, depth 1 → 2 just under check).
    // Third send sees depth=2 and trips the gate.
    await request(app)
      .post('/api/v1/queues/bp-trip/messages')
      .send({ message_body: 'msg-1' })
      .expect(201);
    await request(app)
      .post('/api/v1/queues/bp-trip/messages')
      .send({ message_body: 'msg-2' })
      .expect(201);

    const res = await request(app)
      .post('/api/v1/queues/bp-trip/messages')
      .send({ message_body: 'msg-3' })
      .expect(429);

    expect(res.headers['retry-after']).toBe('7');
    expect(res.body.error).toBe('Backpressure');
    expect(res.body.retry_after_seconds).toBe(7);
    expect(res.body.queue).toBe('bp-trip');
    expect(res.body.message).toMatch(/threshold 2/);
  });

  it('uses default Retry-After of 5 seconds when not configured', async () => {
    await queueService.createQueue({
      queue_name: 'bp-default-retry',
      configuration: { backpressure_threshold: 1 },
    });

    await request(app)
      .post('/api/v1/queues/bp-default-retry/messages')
      .send({ message_body: 'a' })
      .expect(201);

    const res = await request(app)
      .post('/api/v1/queues/bp-default-retry/messages')
      .send({ message_body: 'b' })
      .expect(429);
    expect(res.headers['retry-after']).toBe('5');
  });

  it('lets sends through again once depth drops below threshold', async () => {
    await queueService.createQueue({
      queue_name: 'bp-recover',
      configuration: { backpressure_threshold: 1 },
    });

    // depth 0 → 1
    await request(app)
      .post('/api/v1/queues/bp-recover/messages')
      .send({ message_body: 'first' })
      .expect(201);

    // depth = 1 (== threshold) → 429
    await request(app)
      .post('/api/v1/queues/bp-recover/messages')
      .send({ message_body: 'second' })
      .expect(429);

    // Drain by consuming + deleting the single in-flight message.
    const recvRes = await request(app)
      .get('/api/v1/queues/bp-recover/messages?max_number_of_messages=1')
      .expect(200);
    const handle = recvRes.body.messages[0].receipt_handle;
    await request(app)
      .delete(`/api/v1/queues/bp-recover/messages/${encodeURIComponent(handle)}`)
      .expect(200);

    // depth = 0 → 201
    await request(app)
      .post('/api/v1/queues/bp-recover/messages')
      .send({ message_body: 'third' })
      .expect(201);
  });

  it('threshold = 0 (default) disables backpressure entirely', async () => {
    await queueService.createQueue({
      queue_name: 'bp-disabled',
      configuration: {},
    });

    for (let i = 0; i < 5; i++) {
      await request(app)
        .post('/api/v1/queues/bp-disabled/messages')
        .send({ message_body: `m-${i}` })
        .expect(201);
    }
  });

  it('batch sends honor the same gate', async () => {
    await queueService.createQueue({
      queue_name: 'bp-batch',
      configuration: { backpressure_threshold: 1, backpressure_retry_after_seconds: 3 },
    });

    await request(app)
      .post('/api/v1/queues/bp-batch/messages')
      .send({ message_body: 'fill' })
      .expect(201);

    const res = await request(app)
      .post('/api/v1/queues/bp-batch/messages/batch')
      .send({
        entries: [
          { id: '1', message_body: 'a' },
          { id: '2', message_body: 'b' },
        ],
      })
      .expect(429);

    expect(res.headers['retry-after']).toBe('3');
    expect(res.body.error).toBe('Backpressure');
  });

  it('exposes mq_backpressure_emitted_total counter at /metrics', async () => {
    await queueService.createQueue({
      queue_name: 'bp-metric',
      configuration: { backpressure_threshold: 1 },
    });
    await request(app)
      .post('/api/v1/queues/bp-metric/messages')
      .send({ message_body: 'fill' })
      .expect(201);
    // Trip twice.
    await request(app)
      .post('/api/v1/queues/bp-metric/messages')
      .send({ message_body: 'throttled-1' })
      .expect(429);
    await request(app)
      .post('/api/v1/queues/bp-metric/messages')
      .send({ message_body: 'throttled-2' })
      .expect(429);

    const metrics = await request(app).get('/metrics').expect(200);
    expect(metrics.text).toMatch(/# TYPE mq_backpressure_emitted_total counter/);
    expect(metrics.text).toMatch(/mq_backpressure_emitted_total\{queue="bp-metric"\} 2/);
  });
});

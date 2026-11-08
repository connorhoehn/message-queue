import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';

describe('readiness and draining', () => {
  let service: QueueService;
  beforeEach(() => { service = new QueueService(); });
  afterEach(async () => { await service.shutdownAll(); });

  it('keeps liveness healthy while required storage is unavailable, then recovers', async () => {
    let available = false;
    const app = createApp(service, { insecure: true, checkReady: async () => {
      if (!available) throw Error('private backend details');
    } });
    await request(app).get('/health').expect(200, { status: 'healthy', insecureDevMode: true });
    await request(app).get('/ready').expect(503, { status: 'not_ready', reason: 'storage_unavailable' });
    available = true;
    await request(app).get('/ready').expect(200, { status: 'ready' });
  });

  it('draining rejects new work and readiness without making liveness fail', async () => {
    let draining = false;
    const app = createApp(service, { insecure: true, isDraining: () => draining });
    await request(app).post('/api/v1/queues').send({ queue_name: 'ready-queue', configuration: {} }).expect(201);
    draining = true;
    await request(app).get('/ready').expect(503, { status: 'not_ready', reason: 'draining' });
    await request(app).post('/api/v1/queues/ready-queue/messages').send({ message_body: 'must reject' }).expect(503);
    await request(app).get('/health').expect(200);
    expect((await service.receiveMessage({ queue_name: 'ready-queue' })).messages).toEqual([]);
  });

  it('rechecks draining when a dependency probe finishes after shutdown begins', async () => {
    let draining = false;
    const app = createApp(service, { insecure: true, isDraining: () => draining, checkReady: async () => { draining = true; } });
    await request(app).get('/ready').expect(503, { status: 'not_ready', reason: 'draining' });
  });

  it('bounds a stuck readiness probe', async () => {
    const app = createApp(service, { insecure: true, checkReady: () => new Promise<void>(() => {}) });
    await request(app).get('/ready').timeout(3500).expect(503, { status: 'not_ready', reason: 'storage_unavailable' });
  });
});

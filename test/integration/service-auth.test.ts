import request from 'supertest';
import { createServer, type Server } from 'http';
import { WebSocket } from 'ws';
import { signServiceRequest, SERVICE_AUTH_HEADER, insecureDevMode } from '@connorhoehn/service-runtime';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import { WebSocketService } from '../../src/services/WebSocketService.js';

const keys = ['NODE_ENV', 'MQ_SERVICE_AUTH_SECRET', 'MQ_SERVICE_AUTH_ALLOWED_SERVICES'];
const original = keys.map(key => process.env[key]);
const secret = 'test-mq-service-boundary';
let service: QueueService;
beforeEach(() => {
  process.env.NODE_ENV = 'production';
  process.env.MQ_SERVICE_AUTH_SECRET = secret;
  process.env.MQ_SERVICE_AUTH_ALLOWED_SERVICES = 'platform-api,realtime-examples';
  service = new QueueService();
});
afterEach(async () => {
  await service.shutdownAll();
  keys.forEach((key, index) => { if (original[index] === undefined) delete process.env[key]; else process.env[key] = original[index]; });
});
function sign(method: string, target: string, body = '', caller = 'platform-api') {
  return signServiceRequest({ method, target, body }, { secret, serviceId: caller, audience: 'message-queue' });
}

it.each([undefined, '', '   '])('fails closed in production with secret=%s', async value => {
  if (value === undefined) delete process.env.MQ_SERVICE_AUTH_SECRET;
  else process.env.MQ_SERVICE_AUTH_SECRET = value;
  const app = createApp(service);
  await request(app).get('/health').expect(200);
  await request(app).get('/ready').expect(503);
  await request(app).get('/api/v1/queues').expect(503);
});

it('fails closed with no caller allowlist, including partial development configuration', async () => {
  delete process.env.MQ_SERVICE_AUTH_ALLOWED_SERVICES;
  process.env.NODE_ENV = 'development';
  await request(createApp(service)).get('/api/v1/queues').expect(503);
});

it.each([
  ['GET', '/api/v1/queues'], ['POST', '/api/v1/queues'],
  ['GET', '/api/v1/queues/test/messages'], ['DELETE', '/api/v1/queues/test/messages/receipt'],
  ['PUT', '/api/v1/queues/test/acl'], ['GET', '/api/v1/admin/acls'],
  ['POST', '/api/v1/admin/replication/start'], ['GET', '/metrics'], ['GET', '/admin'],
])('rejects unsigned %s %s before dispatch', async (method, path) => {
  const app = createApp(service);
  const response = await request(app)[method.toLowerCase() as 'get'](path);
  expect(response.status).toBe(401);
  expect(response.body).toEqual({ error: 'SERVICE_AUTH_FAILED' });
});

it('verifies exact body and target, refuses changed requests and unknown services', async () => {
  const app = createApp(service, { insecure: true }); // secret still enforced; insecure only leaves queue ACLs off;
  const path = '/api/v1/queues';
  const body = '{ "queue_name": "signed-queue", "configuration": {} }';
  await request(app).post(path).set('Content-Type', 'application/json')
    .set(SERVICE_AUTH_HEADER, sign('POST', path, body)).send(body).expect(201);
  await request(app).get(path).set(SERVICE_AUTH_HEADER, sign('GET', path)).expect(200);
  await request(app).get(path + '?prefix=other').set(SERVICE_AUTH_HEADER, sign('GET', path)).expect(401);
  await request(app).get(path).set(SERVICE_AUTH_HEADER, sign('POST', path)).expect(401);
  await request(app).get(path).set(SERVICE_AUTH_HEADER, sign('GET', path, '', 'untrusted')).expect(401);
  await request(app).post(path).set('Content-Type', 'application/json')
    .set(SERVICE_AUTH_HEADER, sign('POST', path, body)).send(body.replace('signed-queue', 'changed-queue')).expect(401);
  expect(service.getQueue('changed-queue')).toBeUndefined();
});

it('requires the same service boundary at WebSocket upgrade', async () => {
  const server: Server = createServer(createApp(service));
  const sockets = new WebSocketService(server, service);
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('Expected TCP listener');
  const url = `ws://127.0.0.1:${address.port}/ws`;
  const rejected = new WebSocket(url);
  try {
    await new Promise<void>((resolve, reject) => {
      rejected.on('open', () => reject(new Error('Unsigned socket admitted')));
      rejected.on('error', error => { expect(error.message).toContain('401'); resolve(); });
    });
    const accepted = new WebSocket(url, { headers: { [SERVICE_AUTH_HEADER]: sign('GET', '/ws') } });
    await new Promise<void>((resolve, reject) => { accepted.on('open', resolve); accepted.on('error', reject); });
    accepted.terminate();
    await new Promise<void>(resolve => accepted.once('close', () => resolve()));
  } finally {
    rejected.terminate(); sockets.close();
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
});

describe('host wiring of INSECURE_DEV_MODE', () => {
  it('no flag: insecure is false, no secret answers 503', async () => {
    delete process.env.MQ_SERVICE_AUTH_SECRET;
    delete process.env.MQ_SERVICE_AUTH_ALLOWED_SERVICES;
    process.env.NODE_ENV = 'development';
    const insecure = insecureDevMode({ NODE_ENV: 'development' });
    expect(insecure).toBe(false);
    const app = createApp(service, { insecure });
    await request(app).get('/api/v1/queues').expect(503);
    expect((await request(app).get('/health').expect(200)).body).toEqual({ status: 'healthy' });
  });

  it('flag on outside production: no secret is open and /health says so', async () => {
    delete process.env.MQ_SERVICE_AUTH_SECRET;
    delete process.env.MQ_SERVICE_AUTH_ALLOWED_SERVICES;
    const insecure = insecureDevMode({ INSECURE_DEV_MODE: 'true', NODE_ENV: 'development' });
    expect(insecure).toBe(true);
    const app = createApp(service, { insecure });
    await request(app).get('/api/v1/queues').expect(200);
    expect((await request(app).get('/health').expect(200)).body.insecureDevMode).toBe(true);
  });

  it('flag on in production is still closed', () => {
    expect(insecureDevMode({ INSECURE_DEV_MODE: 'true', NODE_ENV: 'production' })).toBe(false);
  });

  it('a configured secret is enforced even under the flag', async () => {
    const app = createApp(service, { insecure: true });
    await request(app).get('/api/v1/queues').expect(401);
  });
});

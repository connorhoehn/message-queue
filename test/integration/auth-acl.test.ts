// Integration test: auth middleware blocks unauthorized queue access

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import type { Application } from 'express';

const ADMIN = 'Bearer test-admin-token';

describe('Auth ACL Integration', () => {
  let app: Application;
  let queueService: QueueService;
  const queueName = 'test-auth-queue';

  beforeAll(() => {
    // Enable auth for this test
    process.env.AUTH_ENABLED = 'true';
    process.env.MQ_ADMIN_TOKEN = 'test-admin-token';
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  afterAll(() => {
    process.env.AUTH_ENABLED = 'false';
    delete process.env.MQ_ADMIN_TOKEN;
  });

  beforeEach(async () => {
    // Create test queue (operator-only once auth is on)
    await request(app)
      .post('/api/v1/queues')
      .set('Authorization', ADMIN)
      .send({ queue_name: queueName })
      .expect(201);
  });

  afterEach(async () => {
    // Clean up ACL
    await request(app).delete(`/api/v1/admin/acls/${queueName}`).set('Authorization', ADMIN);

    // Clean up queue
    await request(app).delete(`/api/v1/queues/${queueName}`).set('Authorization', ADMIN);
  });

  describe('Send ACL', () => {
    it('should allow client-A to send when ACL permits', async () => {
      // Set ACL allowing only client-A to send
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
        .set('Authorization', ADMIN)
        .send({
          allowSend: ['client-a'],
          allowReceive: [],
          allowAdmin: [],
        })
        .expect(200);

      // client-A can send
      const response = await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .set('Authorization', 'Bearer client-a')
        .send({ message_body: 'test message' })
        .expect(201);

      expect(response.body.message_id).toBeDefined();
    });

    it('should block client-B from sending when ACL denies', async () => {
      // Set ACL allowing only client-A to send
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
        .set('Authorization', ADMIN)
        .send({
          allowSend: ['client-a'],
          allowReceive: [],
          allowAdmin: [],
        })
        .expect(200);

      // client-B gets 403
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .set('Authorization', 'Bearer client-b')
        .send({ message_body: 'test message' })
        .expect(403);
    });
  });

  describe('Receive ACL', () => {
    it('should allow client-A to receive when ACL permits', async () => {
      // Set ACL: client-A can send and receive
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
        .set('Authorization', ADMIN)
        .send({
          allowSend: ['client-a'],
          allowReceive: ['client-a'],
          allowAdmin: [],
        })
        .expect(200);

      // Send a message
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .set('Authorization', 'Bearer client-a')
        .send({ message_body: 'test message' })
        .expect(201);

      // client-A can receive
      const response = await request(app)
        .get(`/api/v1/queues/${queueName}/messages`)
        .set('Authorization', 'Bearer client-a')
        .expect(200);

      expect(response.body.messages).toHaveLength(1);
    });

    it('should block client-B from receiving when ACL denies', async () => {
      // Set ACL: only client-A can receive
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
        .set('Authorization', ADMIN)
        .send({
          allowSend: [],
          allowReceive: ['client-a'],
          allowAdmin: [],
        })
        .expect(200);

      // client-B gets 403
      await request(app)
        .get(`/api/v1/queues/${queueName}/messages`)
        .set('Authorization', 'Bearer client-b')
        .expect(403);
    });
  });

  describe('Admin ACL', () => {
    it('should allow client-A to delete queue when ACL permits', async () => {
      // Set ACL: only client-A has admin access
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
        .set('Authorization', ADMIN)
        .send({
          allowSend: [],
          allowReceive: [],
          allowAdmin: ['client-a'],
        })
        .expect(200);

      // client-A can delete
      await request(app)
        .delete(`/api/v1/queues/${queueName}`)
        .set('Authorization', 'Bearer client-a')
        .expect(200);
    });

    it('should block client-B from admin operations when ACL denies', async () => {
      // Set ACL: only client-A has admin access
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
        .set('Authorization', ADMIN)
        .send({
          allowSend: [],
          allowReceive: [],
          allowAdmin: ['client-a'],
        })
        .expect(200);

      // client-B gets 403 on delete
      await request(app)
        .delete(`/api/v1/queues/${queueName}`)
        .set('Authorization', 'Bearer client-b')
        .expect(403);
    });
  });

  describe('ACL clearing', () => {
    it('should deny every client once the ACL is cleared', async () => {
      // Set restrictive ACL
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
        .set('Authorization', ADMIN)
        .send({
          allowSend: ['client-a'],
          allowReceive: ['client-a'],
          allowAdmin: ['client-a'],
        })
        .expect(200);

      // Verify client-B is blocked
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .set('Authorization', 'Bearer client-b')
        .send({ message_body: 'test' })
        .expect(403);

      // Clear ACL
      await request(app)
        .delete(`/api/v1/admin/acls/${queueName}`)
        .set('Authorization', ADMIN)
        .expect(200);

      // A queue with no access list is closed once auth is on.
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .set('Authorization', 'Bearer client-a')
        .send({ message_body: 'test' })
        .expect(403);
    });
  });

  describe('Missing auth header', () => {
    it('should return 401 when no auth header is provided', async () => {
      // Set ACL requiring auth
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
        .set('Authorization', ADMIN)
        .send({
          allowSend: ['client-a'],
          allowReceive: [],
          allowAdmin: [],
        })
        .expect(200);

      // No auth header is unauthenticated, not an implicit "anonymous" token.
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: 'test' })
        .expect(401);
    });
  });

  describe('Queues with no access list', () => {
    it.each([
      ['post', 'messages', { message_body: 'x' }],
      ['get', 'messages', undefined],
      ['get', 'messages/search?q=x', undefined],
      ['get', 'dlq', undefined],
    ] as const)('denies %s %s with a token and no ACL', async (method, suffix, body) => {
      const call = request(app)[method](`/api/v1/queues/${queueName}/${suffix}`)
        .set('Authorization', 'Bearer client-a');
      await (body ? call.send(body) : call).expect(403);
    });

    it('denies an unauthenticated caller with 401', async () => {
      await request(app).get(`/api/v1/queues/${queueName}/messages`).expect(401);
    });

    it('lets the admin token perform queue admin operations', async () => {
      await request(app).post(`/api/v1/queues/${queueName}/purge`).set('Authorization', ADMIN).expect(200);
    });
  });

  describe('ACL administration', () => {
    it.each([
      ['put', `/api/v1/admin/acls/${queueName}`],
      ['get', `/api/v1/admin/acls/${queueName}`],
      ['delete', `/api/v1/admin/acls/${queueName}`],
      ['get', '/api/v1/admin/acls'],
    ] as const)('%s %s returns 401 without the admin token', async (method, url) => {
      await request(app)[method](url)
        .send({ allowSend: ['x'], allowReceive: ['x'], allowAdmin: ['x'] })
        .expect(401);
    });

    it.each([
      ['put', `/api/v1/admin/acls/${queueName}`],
      ['get', '/api/v1/admin/acls'],
    ] as const)('%s %s returns 403 for a queue admin token', async (method, url) => {
      await request(app).put(`/api/v1/admin/acls/${queueName}`).set('Authorization', ADMIN)
        .send({ allowSend: [], allowReceive: [], allowAdmin: ['client-a'] }).expect(200);
      await request(app)[method](url).set('Authorization', 'Bearer client-a')
        .send({ allowSend: ['client-a'], allowReceive: ['client-a'], allowAdmin: ['client-a'] })
        .expect(403);
    });

    it('never returns token values', async () => {
      await request(app).put(`/api/v1/admin/acls/${queueName}`).set('Authorization', ADMIN)
        .send({ allowSend: ['secret-send'], allowReceive: ['secret-recv'], allowAdmin: ['secret-admin'] })
        .expect(200);
      const list = await request(app).get('/api/v1/admin/acls').set('Authorization', ADMIN).expect(200);
      const one = await request(app).get(`/api/v1/admin/acls/${queueName}`).set('Authorization', ADMIN).expect(200);
      for (const body of [list.body, one.body]) {
        expect(JSON.stringify(body)).not.toMatch(/secret-(send|recv|admin)/);
      }
      expect(one.body.acl).toEqual({ allowSendCount: 1, allowReceiveCount: 1, allowAdminCount: 1 });
    });

    it('rejects a malformed ACL body', async () => {
      await request(app).put(`/api/v1/admin/acls/${queueName}`).set('Authorization', ADMIN)
        .send({ allowSend: 'client-a' }).expect(400);
    });
  });

  describe('Read routes require receive permission', () => {
    beforeEach(async () => {
      await request(app).put(`/api/v1/admin/acls/${queueName}`).set('Authorization', ADMIN)
        .send({ allowSend: ['client-a'], allowReceive: ['client-a'], allowAdmin: [] }).expect(200);
    });

    it.each(['messages/search?q=x', 'dlq'])('%s is 403 without receive permission', async (suffix) => {
      await request(app).get(`/api/v1/queues/${queueName}/${suffix}`)
        .set('Authorization', 'Bearer client-b').expect(403);
    });

    it.each(['messages/search?q=x', 'dlq'])('%s is allowed with receive permission', async (suffix) => {
      await request(app).get(`/api/v1/queues/${queueName}/${suffix}`)
        .set('Authorization', 'Bearer client-a').expect(200);
    });
  });

  describe('Remaining queue and operator routes', () => {
    const q = () => `/api/v1/queues/${queueName}`;
    const adminOnly: Array<[string, 'get' | 'put' | 'delete', () => string]> = [
      ['PUT /admin/quotas/:clientId', 'put', () => '/api/v1/admin/quotas/client-x'],
      ['DELETE /admin/quotas/:clientId', 'delete', () => '/api/v1/admin/quotas/client-x'],
      ['GET /admin/quotas', 'get', () => '/api/v1/admin/quotas'],
      ['GET /admin/quotas/:clientId', 'get', () => '/api/v1/admin/quotas/client-x'],
      ['GET /admin/audit', 'get', () => '/api/v1/admin/audit'],
      ['GET /queues/:q/audit', 'get', () => `${q()}/audit`],
      ['GET /queues/:q/redrive/audit', 'get', () => `${q()}/redrive/audit`],
      ['GET /queues/:q/schema', 'get', () => `${q()}/schema`],
    ];

    beforeEach(async () => {
      await request(app).put(`/api/v1/admin/acls/${queueName}`).set('Authorization', ADMIN)
        .send({ allowSend: ['client-a'], allowReceive: ['client-a'], allowAdmin: ['client-a'] }).expect(200);
    });

    it.each(adminOnly)('%s is 401 without a token', async (_name, method, url) => {
      await request(app)[method](url()).send({ produceMsgsPerSec: 1 }).expect(401);
    });

    it.each(adminOnly)('%s is 403 for a queue token', async (_name, method, url) => {
      await request(app)[method](url()).set('Authorization', 'Bearer client-a')
        .send({ produceMsgsPerSec: 1 }).expect(403);
    });

    it('GET /admin/quotas is served to the admin token', async () => {
      await request(app).get('/api/v1/admin/quotas').set('Authorization', ADMIN).expect(200);
    });

    it.each(['attributes', 'inspect'])('GET /queues/:q/%s is 401 without a token, 403 without receive', async (suffix) => {
      await request(app).get(`${q()}/${suffix}`).expect(401);
      await request(app).get(`${q()}/${suffix}`).set('Authorization', 'Bearer client-b').expect(403);
      await request(app).get(`${q()}/${suffix}`).set('Authorization', 'Bearer client-a').expect(200);
    });

    it('POST /queues/:q/redrive needs send permission on the target queue', async () => {
      const body = { target_queue_name: queueName, max_messages: 1 };
      await request(app).post('/api/v1/queues/some-dlq/redrive').send(body).expect(401);
      await request(app).post('/api/v1/queues/some-dlq/redrive')
        .set('Authorization', 'Bearer client-b').send(body).expect(403);
      // A target the caller cannot send to (no ACL) is refused too.
      await request(app).post('/api/v1/queues/some-dlq/redrive')
        .set('Authorization', 'Bearer client-a').send({ target_queue_name: 'other-queue' }).expect(403);
    });
  });

  describe('Queue lifecycle and listing', () => {
    it('POST /queues is 401 without a token and 403 for a queue token', async () => {
      await request(app).post('/api/v1/queues').send({ queue_name: 'new-q' }).expect(401);
      await request(app).post('/api/v1/queues').set('Authorization', 'Bearer client-a')
        .send({ queue_name: 'new-q' }).expect(403);
    });

    it('PUT /queues/:q is 401 without a token and 403 for a queue token', async () => {
      await request(app).put('/api/v1/queues/new-q').send({}).expect(401);
      await request(app).put('/api/v1/queues/new-q').set('Authorization', 'Bearer client-a').send({}).expect(403);
    });

    it('GET /queues is 401 without a token and lists only queues the token can use', async () => {
      await request(app).put(`/api/v1/admin/acls/${queueName}`).set('Authorization', ADMIN)
        .send({ allowSend: [], allowReceive: ['client-a'], allowAdmin: [] }).expect(200);
      await request(app).post('/api/v1/queues').set('Authorization', ADMIN)
        .send({ queue_name: 'hidden-q' }).expect(201);
      try {
        await request(app).get('/api/v1/queues').expect(401);
        const mine = await request(app).get('/api/v1/queues').set('Authorization', 'Bearer client-a').expect(200);
        expect(mine.body.queues).toEqual([queueName]);
        const none = await request(app).get('/api/v1/queues').set('Authorization', 'Bearer client-b').expect(200);
        expect(none.body.queues).toEqual([]);
        const all = await request(app).get('/api/v1/queues').set('Authorization', ADMIN).expect(200);
        expect(all.body.queues).toEqual(expect.arrayContaining([queueName, 'hidden-q']));
      } finally {
        await request(app).delete('/api/v1/queues/hidden-q').set('Authorization', ADMIN);
      }
    });
  });

  describe('Consumer groups', () => {
    beforeEach(async () => {
      await request(app).put(`/api/v1/admin/acls/${queueName}`).set('Authorization', ADMIN)
        .send({ allowSend: [], allowReceive: ['reader', 'owner'], allowAdmin: ['owner'] }).expect(200);
      // Bind group g1 to the queue (created by a reader).
      await request(app).post('/api/v1/consumer-groups').set('Authorization', 'Bearer reader')
        .send({ group_id: 'g1', queue_name: queueName }).expect(201);
    });

    afterEach(async () => {
      await request(app).delete('/api/v1/consumer-groups/g1').set('Authorization', ADMIN)
        .send({ queue_name: queueName });
    });

    const receiveRoutes: Array<[string, 'get' | 'post', string, Record<string, unknown>]> = [
      ['POST /consumer-groups', 'post', '/api/v1/consumer-groups', { group_id: 'g2' }],
      ['POST /consumer-groups/:g/join', 'post', '/api/v1/consumer-groups/g1/join', { consumer_id: 'c1' }],
      ['POST /consumer-groups/:g/leave', 'post', '/api/v1/consumer-groups/g1/leave', { consumer_id: 'c1' }],
      ['POST /consumer-groups/:g/heartbeat', 'post', '/api/v1/consumer-groups/g1/heartbeat', { consumer_id: 'c1' }],
      ['GET /consumer-groups/:g/offsets', 'get', '/api/v1/consumer-groups/g1/offsets', {}],
      ['GET /consumer-groups/:g', 'get', '/api/v1/consumer-groups/g1', {}],
    ];

    it.each(receiveRoutes)('%s is 401 without a token and 403 without receive on the queue', async (_n, method, url, body) => {
      const payload = { ...body, queue_name: queueName };
      await request(app)[method](url).send(payload).expect(401);
      await request(app)[method](url).set('Authorization', 'Bearer stranger').send(payload).expect(403);
    });

    it('a bound group cannot be reached by naming a different queue', async () => {
      await request(app).post('/api/v1/queues').set('Authorization', ADMIN).send({ queue_name: 'other-q' }).expect(201);
      await request(app).put('/api/v1/admin/acls/other-q').set('Authorization', ADMIN)
        .send({ allowSend: [], allowReceive: ['stranger'], allowAdmin: [] }).expect(200);
      try {
        await request(app).get('/api/v1/consumer-groups/g1').set('Authorization', 'Bearer stranger')
          .query({ queue_name: 'other-q' }).expect(403);
      } finally {
        await request(app).delete('/api/v1/queues/other-q').set('Authorization', ADMIN);
      }
    });

    it('a bound group cannot be re-pointed at another queue (409)', async () => {
      // The reader holds receive on the bound queue, but may not fan the
      // group out of a queue it was never authorised for.
      await request(app).post('/api/v1/consumer-groups/g1/join').set('Authorization', 'Bearer reader')
        .send({ consumer_id: 'c1', queue_name: 'other-q' }).expect(409);
    });

    it('a reader can use the group it is allowed on', async () => {
      await request(app).get('/api/v1/consumer-groups/g1').set('Authorization', 'Bearer reader').expect(200);
    });

    it.each([
      ['DELETE /consumer-groups/:g', 'delete', '/api/v1/consumer-groups/g1', {}],
      ['POST /consumer-groups/:g/offsets', 'post', '/api/v1/consumer-groups/g1/offsets', { partition: 0, offset: 1 }],
    ] as const)('%s needs queue admin: 401 without a token, 403 for a reader', async (_n, method, url, body) => {
      await request(app)[method](url).send(body).expect(401);
      await request(app)[method](url).set('Authorization', 'Bearer reader').send(body).expect(403);
      await request(app)[method](url).set('Authorization', 'Bearer owner').send(body).expect(200);
    });

    it('GET /consumer-groups (all groups) needs the admin token', async () => {
      await request(app).get('/api/v1/consumer-groups').expect(401);
      await request(app).get('/api/v1/consumer-groups').set('Authorization', 'Bearer reader').expect(403);
      await request(app).get('/api/v1/consumer-groups').set('Authorization', ADMIN).expect(200);
    });
  });
});

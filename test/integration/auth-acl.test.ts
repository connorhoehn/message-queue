// Integration test: auth middleware blocks unauthorized queue access

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import type { Application } from 'express';

describe('Auth ACL Integration', () => {
  let app: Application;
  let queueService: QueueService;
  const queueName = 'test-auth-queue';

  beforeAll(() => {
    // Enable auth for this test
    process.env.AUTH_ENABLED = 'true';
    queueService = new QueueService();
    app = createApp(queueService);
  });

  afterAll(() => {
    process.env.AUTH_ENABLED = 'false';
  });

  beforeEach(async () => {
    // Create test queue
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: queueName })
      .expect(201);
  });

  afterEach(async () => {
    // Clean up ACL
    await request(app).delete(`/api/v1/admin/acls/${queueName}`);

    // Clean up queue
    await request(app).delete(`/api/v1/queues/${queueName}`);
  });

  describe('Send ACL', () => {
    it('should allow client-A to send when ACL permits', async () => {
      // Set ACL allowing only client-A to send
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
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
    it('should re-allow all clients after ACL is cleared', async () => {
      // Set restrictive ACL
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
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
        .expect(200);

      // Now client-B can send
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .set('Authorization', 'Bearer client-b')
        .send({ message_body: 'test' })
        .expect(201);
    });
  });

  describe('Missing auth header', () => {
    it('should return 403 when no auth header provided (defaults to anonymous)', async () => {
      // Set ACL requiring auth
      await request(app)
        .put(`/api/v1/admin/acls/${queueName}`)
        .send({
          allowSend: ['client-a'],
          allowReceive: [],
          allowAdmin: [],
        })
        .expect(200);

      // No auth header defaults to 'anonymous' token, which is not in allowSend, so 403
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: 'test' })
        .expect(403);
    });
  });
});

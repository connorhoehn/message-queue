// P4.2 integration test — advisory schemas (default) are stored as
// metadata but NOT enforced on send; `?enforce=true` opts into
// strict enforcement. GET returns the schema plus the current enforce
// state.

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import type { Application } from 'express';

const userSchema = {
  type: 'object',
  required: ['username', 'email'],
  properties: {
    username: { type: 'string', minLength: 3 },
    email: { type: 'string' },
  },
  additionalProperties: false,
};

const validBody = JSON.stringify({ username: 'alice', email: 'alice@x.com' });
const invalidBody = JSON.stringify({ username: 'b' }); // too short + missing email

describe('P4.2 — advisory schema mode (default) + opt-in enforcement', () => {
  let app: Application;
  let queueService: QueueService;
  const queueName = 'p4-2-test-queue';

  beforeAll(() => {
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  beforeEach(async () => {
    await request(app).post('/api/v1/queues').send({ queue_name: queueName });
  });

  afterEach(async () => {
    await request(app).delete(`/api/v1/queues/${queueName}/schema`);
    await request(app).delete(`/api/v1/queues/${queueName}`);
  });

  describe('PUT /schema without ?enforce (advisory default)', () => {
    beforeEach(async () => {
      await request(app)
        .put(`/api/v1/queues/${queueName}/schema`)
        .send(userSchema)
        .expect(200)
        .expect((res) => {
          expect(res.body.success).toBe(true);
          expect(res.body.enforce).toBe(false);
        });
    });

    it('accepts invalid messages (schema is advisory)', async () => {
      const res = await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: invalidBody })
        .expect(201);
      expect(res.body.message_id).toBeDefined();
    });

    it('still accepts valid messages', async () => {
      const res = await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: validBody })
        .expect(201);
      expect(res.body.message_id).toBeDefined();
    });

    it('GET returns the schema with enforce=false', async () => {
      const res = await request(app)
        .get(`/api/v1/queues/${queueName}/schema`)
        .expect(200);
      expect(res.body.schema).toEqual(userSchema);
      expect(res.body.enforce).toBe(false);
    });
  });

  describe('PUT /schema?enforce=true (opt-in enforcement)', () => {
    beforeEach(async () => {
      await request(app)
        .put(`/api/v1/queues/${queueName}/schema?enforce=true`)
        .send(userSchema)
        .expect(200)
        .expect((res) => {
          expect(res.body.success).toBe(true);
          expect(res.body.enforce).toBe(true);
        });
    });

    it('rejects invalid messages with 400', async () => {
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: invalidBody })
        .expect(400);
    });

    it('accepts valid messages', async () => {
      const res = await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: validBody })
        .expect(201);
      expect(res.body.message_id).toBeDefined();
    });

    it('GET returns the schema with enforce=true', async () => {
      const res = await request(app)
        .get(`/api/v1/queues/${queueName}/schema`)
        .expect(200);
      expect(res.body.schema).toEqual(userSchema);
      expect(res.body.enforce).toBe(true);
    });
  });

  describe('toggling enforcement', () => {
    it('PUT without ?enforce after PUT?enforce=true downgrades to advisory', async () => {
      await request(app)
        .put(`/api/v1/queues/${queueName}/schema?enforce=true`)
        .send(userSchema)
        .expect(200);

      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: invalidBody })
        .expect(400);

      await request(app)
        .put(`/api/v1/queues/${queueName}/schema`)
        .send(userSchema)
        .expect(200);

      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: invalidBody })
        .expect(201);

      const get = await request(app)
        .get(`/api/v1/queues/${queueName}/schema`)
        .expect(200);
      expect(get.body.enforce).toBe(false);
    });

    it('?enforce=false explicitly also yields advisory mode', async () => {
      await request(app)
        .put(`/api/v1/queues/${queueName}/schema?enforce=false`)
        .send(userSchema)
        .expect(200)
        .expect((res) => expect(res.body.enforce).toBe(false));
    });
  });

  describe('queue-config-level enforcement (message_schema_enforce)', () => {
    it('advisory by default when message_schema is set but message_schema_enforce is omitted', async () => {
      const advisoryQueue = 'p4-2-advisory-config-queue';
      await queueService.createQueue({
        queue_name: advisoryQueue,
        configuration: { message_schema: userSchema },
      });
      expect(queueService.isQueueSchemaEnforced(advisoryQueue)).toBe(false);

      await expect(
        queueService.sendMessage({
          queue_name: advisoryQueue,
          message_body: invalidBody,
        }),
      ).resolves.toBeDefined();

      await queueService.deleteQueue({ queue_name: advisoryQueue });
    });

    it('enforces when message_schema_enforce: true at queue creation', async () => {
      const strictQueue = 'p4-2-strict-config-queue';
      await queueService.createQueue({
        queue_name: strictQueue,
        configuration: { message_schema: userSchema, message_schema_enforce: true },
      });
      expect(queueService.isQueueSchemaEnforced(strictQueue)).toBe(true);

      await expect(
        queueService.sendMessage({
          queue_name: strictQueue,
          message_body: invalidBody,
        }),
      ).rejects.toThrow(/SchemaValidationError/);

      await queueService.deleteQueue({ queue_name: strictQueue });
    });
  });
});

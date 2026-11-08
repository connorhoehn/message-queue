// Integration test: JSON Schema validation for message bodies

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import type { Application } from 'express';

describe('Schema Validation Integration', () => {
  let app: Application;
  let queueService: QueueService;
  const queueName = 'test-schema-queue';

  const userSchema = {
    type: 'object',
    properties: {
      username: { type: 'string', minLength: 3 },
      email: { type: 'string', format: 'email' },
      age: { type: 'number', minimum: 0 },
    },
    required: ['username', 'email'],
    additionalProperties: false,
  };

  beforeAll(() => {
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  beforeEach(async () => {
    // Create test queue
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: queueName })
      .expect(201);
  });

  afterEach(async () => {
    // Clear schema
    await request(app).delete(`/api/v1/queues/${queueName}/schema`);

    // Clean up queue
    await request(app).delete(`/api/v1/queues/${queueName}`);
  });

  describe('Schema configuration', () => {
    it('should set and retrieve queue schema', async () => {
      // Set schema
      await request(app)
        .put(`/api/v1/queues/${queueName}/schema`)
        .send(userSchema)
        .expect(200);

      // Get schema
      const response = await request(app)
        .get(`/api/v1/queues/${queueName}/schema`)
        .expect(200);

      expect(response.body.schema).toEqual(userSchema);
    });

    it('should return 404 when schema not configured', async () => {
      await request(app)
        .get(`/api/v1/queues/${queueName}/schema`)
        .expect(404);
    });

    it('should clear queue schema', async () => {
      // Set schema
      await request(app)
        .put(`/api/v1/queues/${queueName}/schema`)
        .send(userSchema)
        .expect(200);

      // Clear schema
      await request(app)
        .delete(`/api/v1/queues/${queueName}/schema`)
        .expect(200);

      // Verify cleared
      await request(app)
        .get(`/api/v1/queues/${queueName}/schema`)
        .expect(404);
    });
  });

  describe('Message validation', () => {
    beforeEach(async () => {
      // P4.2: schema validation is now opt-in. These tests assert
      // enforcement behavior, so set ?enforce=true to keep them
      // exercising the strict path.
      await request(app)
        .put(`/api/v1/queues/${queueName}/schema?enforce=true`)
        .send(userSchema)
        .expect(200);
    });

    it('should accept valid message', async () => {
      const validMessage = {
        username: 'alice',
        email: 'alice@example.com',
        age: 30,
      };

      const response = await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: JSON.stringify(validMessage) })
        .expect(201);

      expect(response.body.message_id).toBeDefined();
    });

    it('should reject message missing required field', async () => {
      const invalidMessage = {
        username: 'bob',
        // missing email
      };

      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: JSON.stringify(invalidMessage) })
        .expect(400);
    });

    it('should reject message with invalid field type', async () => {
      const invalidMessage = {
        username: 'charlie',
        email: 'charlie@example.com',
        age: 'not-a-number', // should be number
      };

      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: JSON.stringify(invalidMessage) })
        .expect(400);
    });

    it('should reject message with too-short string', async () => {
      const invalidMessage = {
        username: 'ab', // minLength: 3
        email: 'test@example.com',
      };

      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: JSON.stringify(invalidMessage) })
        .expect(400);
    });

    it('should reject message with additional properties', async () => {
      const invalidMessage = {
        username: 'dave',
        email: 'dave@example.com',
        unexpected_field: 'value', // additionalProperties: false
      };

      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: JSON.stringify(invalidMessage) })
        .expect(400);
    });

    it('should reject non-JSON message when schema configured', async () => {
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: 'plain text message' })
        .expect(400);
    });
  });

  describe('Schema removal allows any message', () => {
    it('should accept any message after schema cleared', async () => {
      // Set schema
      await request(app)
        .put(`/api/v1/queues/${queueName}/schema`)
        .send(userSchema)
        .expect(200);

      // Clear schema
      await request(app)
        .delete(`/api/v1/queues/${queueName}/schema`)
        .expect(200);

      // Now any message should work
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: 'any text' })
        .expect(201);

      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: JSON.stringify({ random: 'object' }) })
        .expect(201);
    });
  });
});

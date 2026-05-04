// Integration test: quota middleware enforces rate limits

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import type { Application } from 'express';

describe('Quota Rate Limit Integration', () => {
  let app: Application;
  let queueService: QueueService;
  const queueName = 'test-quota-queue';
  const clientId = 'test-client';

  beforeAll(() => {
    // Enable quota for these tests
    process.env.QUOTA_ENABLED = 'true';
    queueService = new QueueService();
    app = createApp(queueService);
  });

  afterAll(() => {
    process.env.QUOTA_ENABLED = 'false';
  });

  beforeEach(async () => {
    // Create test queue
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: queueName })
      .expect(201);
  });

  afterEach(async () => {
    // Clear quota
    await request(app).delete(`/api/v1/admin/quotas/${clientId}`);

    // Clean up queue
    await request(app).delete(`/api/v1/queues/${queueName}`);
  });

  describe('Send rate limiting', () => {
    it('should enforce send rate limit', async () => {
      // Set rate limit: 5 messages per second
      await request(app)
        .put(`/api/v1/admin/quotas/${clientId}`)
        .send({
          produceMsgsPerSec: 5,
          consumeMsgsPerSec: 100,
        })
        .expect(200);

      // Send 10 messages rapidly
      const results = await Promise.all(
        Array(10)
          .fill(0)
          .map(() =>
            request(app)
              .post(`/api/v1/queues/${queueName}/messages`)
              .set('X-API-Key', clientId)
              .send({ message_body: 'test message' })
          )
      );

      // Count successes and rate limit errors
      const successes = results.filter((r) => r.status === 201);
      const rateLimited = results.filter((r) => r.status === 429);

      // First 5 should succeed, remaining 5 should be rate-limited
      expect(successes.length).toBe(5);
      expect(rateLimited.length).toBe(5);

      // Rate-limited responses should include Retry-After header
      const retryAfter = rateLimited[0].headers['retry-after'];
      expect(retryAfter).toBeDefined();
      expect(parseInt(retryAfter, 10)).toBeGreaterThan(0);
    });

    it('should allow sends after rate limit window resets', async () => {
      // Set rate limit: 3 messages per second
      await request(app)
        .put(`/api/v1/admin/quotas/${clientId}`)
        .send({
          produceMsgsPerSec: 3,
          consumeMsgsPerSec: 100,
        })
        .expect(200);

      // Send 3 messages (should all succeed)
      for (let i = 0; i < 3; i++) {
        await request(app)
          .post(`/api/v1/queues/${queueName}/messages`)
          .set('X-API-Key', clientId)
          .send({ message_body: `message ${i}` })
          .expect(201);
      }

      // 4th message should be rate-limited
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .set('X-API-Key', clientId)
        .send({ message_body: 'overflow message' })
        .expect(429);

      // Wait for window to reset (1 second + buffer)
      await new Promise((resolve) => setTimeout(resolve, 1200));

      // Should succeed after window reset
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .set('X-API-Key', clientId)
        .send({ message_body: 'after reset' })
        .expect(201);
    });
  });

  describe('Receive rate limiting', () => {
    beforeEach(async () => {
      // Pre-populate queue with messages
      for (let i = 0; i < 10; i++) {
        await request(app)
          .post(`/api/v1/queues/${queueName}/messages`)
          .send({ message_body: `message ${i}` });
      }
    });

    it('should enforce receive rate limit', async () => {
      // Set rate limit: 3 receives per second
      await request(app)
        .put(`/api/v1/admin/quotas/${clientId}`)
        .send({
          produceMsgsPerSec: 100,
          consumeMsgsPerSec: 3,
        })
        .expect(200);

      // Try to receive 5 messages rapidly
      const results = await Promise.all(
        Array(5)
          .fill(0)
          .map(() =>
            request(app)
              .get(`/api/v1/queues/${queueName}/messages`)
              .set('X-API-Key', clientId)
          )
      );

      const successes = results.filter((r) => r.status === 200);
      const rateLimited = results.filter((r) => r.status === 429);

      expect(successes.length).toBe(3);
      expect(rateLimited.length).toBe(2);
    });
  });

  describe('Quota clearing', () => {
    it('should remove rate limits after quota cleared', async () => {
      // Set restrictive rate limit
      await request(app)
        .put(`/api/v1/admin/quotas/${clientId}`)
        .send({
          produceMsgsPerSec: 2,
          consumeMsgsPerSec: 2,
        })
        .expect(200);

      // Verify rate limit is enforced
      const results1 = await Promise.all(
        Array(5)
          .fill(0)
          .map(() =>
            request(app)
              .post(`/api/v1/queues/${queueName}/messages`)
              .set('X-API-Key', clientId)
              .send({ message_body: 'test' })
          )
      );
      expect(results1.filter((r) => r.status === 429).length).toBeGreaterThan(0);

      // Clear quota
      await request(app)
        .delete(`/api/v1/admin/quotas/${clientId}`)
        .expect(200);

      // Wait for window reset
      await new Promise((resolve) => setTimeout(resolve, 1200));

      // Now all sends should succeed (no quota)
      const results2 = await Promise.all(
        Array(5)
          .fill(0)
          .map(() =>
            request(app)
              .post(`/api/v1/queues/${queueName}/messages`)
              .set('X-API-Key', clientId)
              .send({ message_body: 'test' })
          )
      );
      expect(results2.every((r) => r.status === 201)).toBe(true);
    });
  });

  describe('Quota listing', () => {
    it('should list all configured quotas', async () => {
      // Set quota for client-a
      await request(app)
        .put('/api/v1/admin/quotas/client-a')
        .send({
          produceMsgsPerSec: 10,
          consumeMsgsPerSec: 20,
        })
        .expect(200);

      // Set quota for client-b
      await request(app)
        .put('/api/v1/admin/quotas/client-b')
        .send({
          produceMsgsPerSec: 5,
          consumeMsgsPerSec: 15,
        })
        .expect(200);

      // List all quotas
      const response = await request(app)
        .get('/api/v1/admin/quotas')
        .expect(200);

      expect(response.body.quotas).toBeDefined();

      // Convert array or map structure to array format
      const quotaArray = Array.isArray(response.body.quotas)
        ? response.body.quotas
        : Object.entries(response.body.quotas).map(([clientId, limits]) => ({ clientId, limits }));

      expect(quotaArray.length).toBeGreaterThanOrEqual(2);

      // distributed-core returns 'identity' field, not 'clientId'
      const clientAQuota = quotaArray.find((q: any) => (q.identity || q.clientId) === 'client-a');
      expect(clientAQuota).toBeDefined();
      expect(clientAQuota.limits.produceMsgsPerSec).toBe(10);

      // Clean up
      await request(app).delete('/api/v1/admin/quotas/client-a');
      await request(app).delete('/api/v1/admin/quotas/client-b');
    });
  });
});

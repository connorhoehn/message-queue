// P5 Phase 1 — max_depth hard-quota enforcement tests.
//
// Covers:
//   1. Queue with max_depth=5: 5 sends succeed, 6th throws/returns 429
//   2. errorPayload shape: error, queueId, currentDepth, maxDepth, retryAfter
//   3. Queue without max_depth: no limit (20 sends all succeed)
//   4. max_depth=0: treated as unlimited (same as absent)
//   5. HTTP route: POST to full queue → 429 + Retry-After header
//   6. After consume + ack, depth drops → subsequent send succeeds

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import { QueueDepthExceededError } from '../../src/services/QueueDepthExceededError.js';
import type { Application } from 'express';

describe('P5 Phase 1 — max_depth quota enforcement', () => {
  let app: Application;
  let queueService: QueueService;

  beforeEach(() => {
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  afterEach(async () => {
    await queueService.shutdown(2000);
  });

  // -------------------------------------------------------------------------
  // Unit-layer: QueueService.sendMessage throws QueueDepthExceededError
  // -------------------------------------------------------------------------

  describe('unit — QueueService.sendMessage', () => {
    it('sends exactly max_depth messages without error', async () => {
      await queueService.createQueue({
        queue_name: 'depth-unit-1',
        configuration: { max_depth: 5 },
      });

      for (let i = 0; i < 5; i++) {
        const res = await queueService.sendMessage({
          queue_name: 'depth-unit-1',
          message_body: `msg-${i}`,
        });
        expect(res.message_id).toBeDefined();
      }
    });

    it('throws QueueDepthExceededError on the (max_depth + 1)th send', async () => {
      await queueService.createQueue({
        queue_name: 'depth-unit-2',
        configuration: { max_depth: 5 },
      });

      for (let i = 0; i < 5; i++) {
        await queueService.sendMessage({
          queue_name: 'depth-unit-2',
          message_body: `msg-${i}`,
        });
      }

      await expect(
        queueService.sendMessage({
          queue_name: 'depth-unit-2',
          message_body: 'overflow',
        }),
      ).rejects.toThrow(QueueDepthExceededError);
    });

    it('errorPayload carries expected fields', async () => {
      await queueService.createQueue({
        queue_name: 'depth-unit-3',
        configuration: { max_depth: 3 },
      });

      for (let i = 0; i < 3; i++) {
        await queueService.sendMessage({
          queue_name: 'depth-unit-3',
          message_body: `msg-${i}`,
        });
      }

      let caught: QueueDepthExceededError | undefined;
      try {
        await queueService.sendMessage({
          queue_name: 'depth-unit-3',
          message_body: 'overflow',
        });
      } catch (err) {
        if (err instanceof QueueDepthExceededError) {
          caught = err;
        }
      }

      expect(caught).toBeDefined();
      expect(caught!.errorPayload).toMatchObject({
        error: 'QUEUE_DEPTH_EXCEEDED',
        queueId: 'depth-unit-3',
        currentDepth: 3,
        maxDepth: 3,
        retryAfter: expect.any(Number),
      });
      expect(caught!.retryAfter).toBeGreaterThan(0);
    });

    it('queue without max_depth has no limit — 20 messages all succeed', async () => {
      await queueService.createQueue({
        queue_name: 'depth-unit-unlimited',
        configuration: {},
      });

      for (let i = 0; i < 20; i++) {
        const res = await queueService.sendMessage({
          queue_name: 'depth-unit-unlimited',
          message_body: `msg-${i}`,
        });
        expect(res.message_id).toBeDefined();
      }
    });

    it('max_depth=0 is treated as unlimited', async () => {
      await queueService.createQueue({
        queue_name: 'depth-unit-zero',
        configuration: { max_depth: 0 },
      });

      for (let i = 0; i < 20; i++) {
        const res = await queueService.sendMessage({
          queue_name: 'depth-unit-zero',
          message_body: `msg-${i}`,
        });
        expect(res.message_id).toBeDefined();
      }
    });

    it('after consuming and acking a message, depth drops and next send succeeds', async () => {
      await queueService.createQueue({
        queue_name: 'depth-unit-drain',
        configuration: { max_depth: 2 },
      });

      // Fill to cap.
      await queueService.sendMessage({ queue_name: 'depth-unit-drain', message_body: 'a' });
      await queueService.sendMessage({ queue_name: 'depth-unit-drain', message_body: 'b' });

      // Verify cap is enforced.
      await expect(
        queueService.sendMessage({ queue_name: 'depth-unit-drain', message_body: 'c' }),
      ).rejects.toThrow(QueueDepthExceededError);

      // Drain one message via receive + delete.
      const received = await queueService.receiveMessage({
        queue_name: 'depth-unit-drain',
        max_number_of_messages: 1,
      });
      expect(received.messages.length).toBe(1);
      await queueService.deleteMessage({
        queue_name: 'depth-unit-drain',
        receipt_handle: received.messages[0].receipt_handle,
      });

      // Now depth is 1; send should succeed.
      const afterDrain = await queueService.sendMessage({
        queue_name: 'depth-unit-drain',
        message_body: 'new-msg',
      });
      expect(afterDrain.message_id).toBeDefined();
    });
  });

  // -------------------------------------------------------------------------
  // HTTP integration: POST /api/v1/queues/:name/messages → 429
  // -------------------------------------------------------------------------

  describe('HTTP integration — POST /api/v1/queues/:name/messages', () => {
    const queueName = 'http-depth-queue';

    beforeEach(async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: queueName, configuration: { max_depth: 3 } })
        .expect(201);
    });

    afterEach(async () => {
      await request(app).delete(`/api/v1/queues/${queueName}`);
    });

    it('fills to max_depth — all succeed', async () => {
      for (let i = 0; i < 3; i++) {
        await request(app)
          .post(`/api/v1/queues/${queueName}/messages`)
          .send({ message_body: `msg-${i}` })
          .expect(201);
      }
    });

    it('(max_depth+1)th send returns 429 with structured body', async () => {
      // Fill to cap.
      for (let i = 0; i < 3; i++) {
        await request(app)
          .post(`/api/v1/queues/${queueName}/messages`)
          .send({ message_body: `msg-${i}` })
          .expect(201);
      }

      // Overflow send.
      const res = await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: 'overflow' })
        .expect(429);

      expect(res.body.error).toBe('QUEUE_DEPTH_EXCEEDED');
      expect(res.body.queueId).toBe(queueName);
      expect(res.body.currentDepth).toBe(3);
      expect(res.body.maxDepth).toBe(3);
      expect(typeof res.body.retryAfter).toBe('number');
      expect(res.body.retryAfter).toBeGreaterThan(0);
    });

    it('Retry-After header is set on 429', async () => {
      for (let i = 0; i < 3; i++) {
        await request(app)
          .post(`/api/v1/queues/${queueName}/messages`)
          .send({ message_body: `msg-${i}` })
          .expect(201);
      }

      const res = await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: 'overflow' })
        .expect(429);

      const retryAfterHeader = res.headers['retry-after'];
      expect(retryAfterHeader).toBeDefined();
      expect(parseInt(retryAfterHeader, 10)).toBeGreaterThan(0);
    });

    it('after consuming + acking a message the next HTTP send succeeds', async () => {
      // Fill to cap.
      for (let i = 0; i < 3; i++) {
        await request(app)
          .post(`/api/v1/queues/${queueName}/messages`)
          .send({ message_body: `msg-${i}` })
          .expect(201);
      }

      // Confirm 429.
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: 'overflow' })
        .expect(429);

      // Drain one.
      const receiveRes = await request(app)
        .get(`/api/v1/queues/${queueName}/messages`)
        .query({ max_number_of_messages: 1 })
        .expect(200);

      const msg = receiveRes.body.messages[0];
      expect(msg).toBeDefined();

      await request(app)
        .delete(`/api/v1/queues/${queueName}/messages/${msg.receipt_handle}`)
        .expect(200);

      // Should now be accepted.
      await request(app)
        .post(`/api/v1/queues/${queueName}/messages`)
        .send({ message_body: 'after-drain' })
        .expect(201);
    });
  });

  // -------------------------------------------------------------------------
  // sendMessageBatch also honours max_depth
  // -------------------------------------------------------------------------

  describe('unit — QueueService.sendMessageBatch', () => {
    it('throws QueueDepthExceededError when queue is full before batch', async () => {
      await queueService.createQueue({
        queue_name: 'depth-batch-1',
        configuration: { max_depth: 2 },
      });

      // Fill the queue.
      await queueService.sendMessage({ queue_name: 'depth-batch-1', message_body: 'a' });
      await queueService.sendMessage({ queue_name: 'depth-batch-1', message_body: 'b' });

      // A batch attempt should also be rejected.
      await expect(
        queueService.sendMessageBatch({
          queue_name: 'depth-batch-1',
          entries: [{ id: '1', message_body: 'batch-msg' }],
        }),
      ).rejects.toThrow(QueueDepthExceededError);
    });
  });
});

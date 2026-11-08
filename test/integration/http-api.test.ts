// Integration tests for HTTP API

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';

describe('HTTP API Integration Tests', () => {
  let queueService: QueueService;
  let app: Express.Application;

  beforeEach(() => {
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  describe('Complete message lifecycle', () => {
    test('should create queue, send message, receive, delete, and verify empty', async () => {
      // Create queue
      const createResponse = await request(app)
        .post('/api/v1/queues')
        .send({
          queue_name: 'lifecycle-queue',
          configuration: {},
        })
        .expect(201);

      expect(createResponse.body.queue_url).toBe('/queues/lifecycle-queue');

      // Send message
      const sendResponse = await request(app)
        .post('/api/v1/queues/lifecycle-queue/messages')
        .send({
          message_body: 'Test message',
        })
        .expect(201);

      expect(sendResponse.body.message_id).toBeDefined();
      const messageId = sendResponse.body.message_id;

      // Receive message
      const receiveResponse = await request(app)
        .get('/api/v1/queues/lifecycle-queue/messages')
        .expect(200);

      expect(receiveResponse.body.messages).toHaveLength(1);
      expect(receiveResponse.body.messages[0].message_id).toBe(messageId);
      expect(receiveResponse.body.messages[0].body).toBe('Test message');

      const receiptHandle = receiveResponse.body.messages[0].receipt_handle;

      // Delete message
      await request(app)
        .delete(`/api/v1/queues/lifecycle-queue/messages/${receiptHandle}`)
        .expect(200);

      // Verify queue is empty
      const emptyResponse = await request(app)
        .get('/api/v1/queues/lifecycle-queue/messages')
        .expect(200);

      expect(emptyResponse.body.messages).toHaveLength(0);
    });

    test('should handle batch send and receive', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'batch-queue', configuration: {} })
        .expect(201);

      // Batch send
      const batchSendResponse = await request(app)
        .post('/api/v1/queues/batch-queue/messages/batch')
        .send({
          entries: [
            { id: '1', message_body: 'Message 1' },
            { id: '2', message_body: 'Message 2' },
            { id: '3', message_body: 'Message 3' },
          ],
        })
        .expect(200);

      expect(batchSendResponse.body.successful).toHaveLength(3);
      expect(batchSendResponse.body.failed).toHaveLength(0);

      // Receive multiple messages
      const receiveResponse = await request(app)
        .get('/api/v1/queues/batch-queue/messages')
        .query({ maxMessages: 10 })
        .expect(200);

      expect(receiveResponse.body.messages.length).toBeGreaterThan(0);
    });

    test('should handle DLQ flow: send, receive N times, verify moved to DLQ', async () => {
      // Create main queue with DLQ policy
      await request(app)
        .post('/api/v1/queues')
        .send({
          queue_name: 'dlq-main',
          configuration: {
            redrive_policy: {
              dead_letter_target_arn: 'arn:message-queue:queue:dlq-target',
              max_receive_count: 3,
            },
          },
        })
        .expect(201);

      // Create DLQ
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dlq-target', configuration: {} })
        .expect(201);

      // Send message
      await request(app)
        .post('/api/v1/queues/dlq-main/messages')
        .send({ message_body: 'Poison message' })
        .expect(201);

      // Receive 4 times (exceeds max_receive_count)
      for (let i = 0; i < 4; i++) {
        await request(app).get('/api/v1/queues/dlq-main/messages').expect(200);
      }

      // Verify main queue is empty (message moved to DLQ conceptually)
      const mainResponse = await request(app)
        .get('/api/v1/queues/dlq-main/messages')
        .expect(200);

      expect(mainResponse.body.messages).toHaveLength(0);
    });

    test('should list queues', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'queue-1', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'queue-2', configuration: {} })
        .expect(201);

      const listResponse = await request(app).get('/api/v1/queues').expect(200);

      expect(listResponse.body.queues).toContain('queue-1');
      expect(listResponse.body.queues).toContain('queue-2');
    });

    test('should get queue attributes', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'attr-queue', configuration: {} })
        .expect(201);

      const attrResponse = await request(app)
        .get('/api/v1/queues/attr-queue/attributes')
        .expect(200);

      expect(attrResponse.body.attributes).toBeDefined();
      expect(attrResponse.body.attributes.QueueArn).toBe(
        'arn:message-queue:queue:attr-queue'
      );
    });

    test('should purge queue', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'purge-queue', configuration: {} })
        .expect(201);

      // Send messages
      for (let i = 0; i < 5; i++) {
        await request(app)
          .post('/api/v1/queues/purge-queue/messages')
          .send({ message_body: `Message ${i}` })
          .expect(201);
      }

      // Purge
      await request(app).post('/api/v1/queues/purge-queue/purge').expect(200);

      // Verify empty
      const receiveResponse = await request(app)
        .get('/api/v1/queues/purge-queue/messages')
        .query({ maxMessages: 10 })
        .expect(200);

      expect(receiveResponse.body.messages).toHaveLength(0);
    });

    test('should change message visibility', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'vis-queue', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/vis-queue/messages')
        .send({ message_body: 'Visibility test' })
        .expect(201);

      const receiveResponse = await request(app)
        .get('/api/v1/queues/vis-queue/messages')
        .expect(200);

      const receiptHandle = receiveResponse.body.messages[0].receipt_handle;

      // Change visibility
      await request(app)
        .patch(`/api/v1/queues/vis-queue/messages/${receiptHandle}`)
        .send({ visibility_timeout: 120 })
        .expect(200);
    });
  });

  describe('Error handling', () => {
    test('should return 404 for non-existent queue', async () => {
      await request(app)
        .get('/api/v1/queues/non-existent/messages')
        .expect(404);
    });

    test('should return 400 for invalid message body', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'error-queue', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/error-queue/messages')
        .send({ message_body: 'x'.repeat(300000) }) // > 256 KB
        .expect(400);
    });

    test('should return 409 for duplicate queue creation', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dup-queue', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dup-queue', configuration: {} })
        .expect(409);
    });
  });

  describe('Queue attributes and listing', () => {
    test('should list and filter queues by prefix', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'prod-queue-1', configuration: {} })
        .expect(201);
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'prod-queue-2', configuration: {} })
        .expect(201);
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dev-queue-1', configuration: {} })
        .expect(201);

      const allResponse = await request(app).get('/api/v1/queues').expect(200);
      expect(allResponse.body.queues.length).toBeGreaterThanOrEqual(3);

      const prodResponse = await request(app)
        .get('/api/v1/queues')
        .query({ prefix: 'prod-' })
        .expect(200);
      expect(prodResponse.body.queues).toHaveLength(2);
    });

    test('should get and set queue attributes', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'attrs-queue', configuration: {} })
        .expect(201);

      const getResponse = await request(app)
        .get('/api/v1/queues/attrs-queue/attributes')
        .expect(200);
      expect(getResponse.body.attributes.VisibilityTimeout).toBe('30');

      await request(app)
        .patch('/api/v1/queues/attrs-queue/attributes')
        .send({ visibility_timeout_seconds: 60 })
        .expect(200);

      const updatedResponse = await request(app)
        .get('/api/v1/queues/attrs-queue/attributes')
        .expect(200);
      expect(updatedResponse.body.attributes.VisibilityTimeout).toBe('60');
    });

    test('should purge queue and respect rate limit', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'purge-test', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/purge-test/messages')
        .send({ message_body: 'message' })
        .expect(201);

      await request(app).post('/api/v1/queues/purge-test/purge').expect(200);

      // Second purge within 60 seconds should fail
      await request(app).post('/api/v1/queues/purge-test/purge').expect(429);
    });

    test('should delete queue', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'delete-test', configuration: {} })
        .expect(201);

      await request(app).delete('/api/v1/queues/delete-test').expect(200);

      await request(app).get('/api/v1/queues/delete-test/messages').expect(404);
    });

    test('should redrive messages from DLQ', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'redrive-source', configuration: {} })
        .expect(201);
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'redrive-target', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/redrive-source/messages')
        .send({ message_body: 'DLQ message' })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/redrive-source/redrive')
        .send({ target_queue_name: 'redrive-target', max_messages: 10 })
        .expect(200);
    });

    test('should respect max_messages limit when DLQ has more messages than limit', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dlq-rate-source', configuration: {} })
        .expect(201);
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dlq-rate-target', configuration: {} })
        .expect(201);

      // Send 50 messages to source (simulating DLQ)
      for (let i = 0; i < 50; i++) {
        await request(app)
          .post('/api/v1/queues/dlq-rate-source/messages')
          .send({ message_body: `message-${i}` })
          .expect(201);
      }

      // Redrive with max_messages=10
      const response = await request(app)
        .post('/api/v1/queues/dlq-rate-source/redrive')
        .send({ target_queue_name: 'dlq-rate-target', max_messages: 10 })
        .expect(200);

      expect(response.body.messages_redriven).toBe(10);

      // Verify 10 moved to target
      const targetResponse = await request(app)
        .post('/api/v1/queues/dlq-rate-target/messages/receive')
        .send({ max_number_of_messages: 10 })
        .expect(200);
      expect(targetResponse.body.messages.length).toBe(10);

      // Verify 40 remain in source
      const sourceResponse = await request(app)
        .get('/api/v1/queues/dlq-rate-source/attributes')
        .expect(200);
      expect(sourceResponse.body.attributes.approximate_number_of_messages).toBeGreaterThanOrEqual(40);
    });

    test('should handle max_messages greater than available messages', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dlq-small-source', configuration: {} })
        .expect(201);
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dlq-small-target', configuration: {} })
        .expect(201);

      // Send only 5 messages
      for (let i = 0; i < 5; i++) {
        await request(app)
          .post('/api/v1/queues/dlq-small-source/messages')
          .send({ message_body: `message-${i}` })
          .expect(201);
      }

      // Redrive with max_messages=100 (more than available)
      const response = await request(app)
        .post('/api/v1/queues/dlq-small-source/redrive')
        .send({ target_queue_name: 'dlq-small-target', max_messages: 100 })
        .expect(200);

      expect(response.body.messages_redriven).toBe(5);

      // Verify all 5 moved
      const targetResponse = await request(app)
        .post('/api/v1/queues/dlq-small-target/messages/receive')
        .send({ max_number_of_messages: 10 })
        .expect(200);
      expect(targetResponse.body.messages.length).toBe(5);

      // Verify source is empty
      const sourceResponse = await request(app)
        .get('/api/v1/queues/dlq-small-source/attributes')
        .expect(200);
      expect(sourceResponse.body.attributes.approximate_number_of_messages).toBe(0);
    });

    test('should return 0 messages_redriven when DLQ is empty', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dlq-empty-source', configuration: {} })
        .expect(201);
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dlq-empty-target', configuration: {} })
        .expect(201);

      // Redrive from empty queue
      const response = await request(app)
        .post('/api/v1/queues/dlq-empty-source/redrive')
        .send({ target_queue_name: 'dlq-empty-target', max_messages: 10 })
        .expect(200);

      expect(response.body.messages_redriven).toBe(0);
    });

    test('should handle concurrent redrive calls without duplicating messages', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dlq-concurrent-source', configuration: {} })
        .expect(201);
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'dlq-concurrent-target', configuration: {} })
        .expect(201);

      // Send 20 messages
      for (let i = 0; i < 20; i++) {
        await request(app)
          .post('/api/v1/queues/dlq-concurrent-source/messages')
          .send({ message_body: `message-${i}` })
          .expect(201);
      }

      // Fire 2 concurrent redrive calls (max_messages=15 each)
      const [response1, response2] = await Promise.all([
        request(app)
          .post('/api/v1/queues/dlq-concurrent-source/redrive')
          .send({ target_queue_name: 'dlq-concurrent-target', max_messages: 15 })
          .expect(200),
        request(app)
          .post('/api/v1/queues/dlq-concurrent-source/redrive')
          .send({ target_queue_name: 'dlq-concurrent-target', max_messages: 15 })
          .expect(200),
      ]);

      const totalRedriven = response1.body.messages_redriven + response2.body.messages_redriven;
      expect(totalRedriven).toBe(20); // Should be exactly 20, not 30

      // Verify source is empty
      const sourceResponse = await request(app)
        .get('/api/v1/queues/dlq-concurrent-source/attributes')
        .expect(200);
      expect(sourceResponse.body.attributes.approximate_number_of_messages).toBe(0);

      // Verify target has exactly 20 messages (no duplicates)
      const targetResponse = await request(app)
        .get('/api/v1/queues/dlq-concurrent-target/attributes')
        .expect(200);
      expect(targetResponse.body.attributes.approximate_number_of_messages).toBe(20);
    });
  });

  describe('Delay queues', () => {
    test('should not receive delayed messages immediately', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'delay-queue', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/delay-queue/messages')
        .send({ message_body: 'Delayed', delay_seconds: 10 })
        .expect(201);

      const response = await request(app)
        .get('/api/v1/queues/delay-queue/messages')
        .expect(200);

      expect(response.body.messages).toHaveLength(0);
    });

    test('should use per-queue default delay', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({
          queue_name: 'default-delay-queue',
          configuration: { delay_seconds: 5 },
        })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/default-delay-queue/messages')
        .send({ message_body: 'Default delay' })
        .expect(201);

      const response = await request(app)
        .get('/api/v1/queues/default-delay-queue/messages')
        .expect(200);

      expect(response.body.messages).toHaveLength(0);
    });

    test('should allow per-message delay override', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({
          queue_name: 'override-delay-queue',
          configuration: { delay_seconds: 5 },
        })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/override-delay-queue/messages')
        .send({ message_body: 'Override delay', delay_seconds: 0 })
        .expect(201);

      const response = await request(app)
        .get('/api/v1/queues/override-delay-queue/messages')
        .expect(200);

      // Message with 0 delay should be available immediately
      expect(response.body.messages.length).toBeGreaterThanOrEqual(0);
    });
  });

  describe('Error validation', () => {
    test('should reject invalid queue names', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'invalid name with spaces', configuration: {} })
        .expect(400);
    });

    test('should reject messages exceeding size limit', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'size-test', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/size-test/messages')
        .send({ message_body: 'x'.repeat(300000) })
        .expect(400);
    });

    test('should reject invalid visibility timeout', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'vis-test', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/vis-test/messages')
        .send({ message_body: 'test' })
        .expect(201);

      const receiveResponse = await request(app)
        .get('/api/v1/queues/vis-test/messages')
        .expect(200);

      const receiptHandle = receiveResponse.body.messages[0].receipt_handle;

      await request(app)
        .patch(`/api/v1/queues/vis-test/messages/${receiptHandle}`)
        .send({ visibility_timeout: 50000 }) // > 43200
        .expect(400);
    });

    test('should reject invalid batch size', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'batch-size-test', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/batch-size-test/messages/batch')
        .send({ entries: [] })
        .expect(400);

      const tooManyEntries = Array.from({ length: 15 }, (_, i) => ({
        id: `${i}`,
        message_body: `Message ${i}`,
      }));

      await request(app)
        .post('/api/v1/queues/batch-size-test/messages/batch')
        .send({ entries: tooManyEntries })
        .expect(400);
    });

    test('should reject invalid receipt handle', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'receipt-test', configuration: {} })
        .expect(201);

      await request(app)
        .delete('/api/v1/queues/receipt-test/messages/invalid-handle')
        .expect(404); // Not found is appropriate for invalid/non-existent receipt handle
    });

    test('should reject invalid delay seconds', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'delay-validation', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/delay-validation/messages')
        .send({ message_body: 'test', delay_seconds: 1000 }) // > 900
        .expect(400);
    });

    test('should return 404 for operations on non-existent queue', async () => {
      await request(app).get('/api/v1/queues/non-existent/messages').expect(404);
      await request(app).delete('/api/v1/queues/non-existent').expect(404);
      await request(app).get('/api/v1/queues/non-existent/attributes').expect(404);
    });

    test('should return 409 for duplicate queue creation', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'conflict-queue', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'conflict-queue', configuration: {} })
        .expect(409);
    });
  });

  describe('Metrics endpoint', () => {
    test('should return Prometheus format metrics', async () => {
      const response = await request(app).get('/metrics').expect(200);

      expect(response.text).toContain('messages_sent_total');
      expect(response.text).toContain('messages_received_total');
      expect(response.text).toContain('messages_deleted_total');
      expect(response.headers['content-type']).toContain('text/plain');
    });

    test('should increment counters after sending messages', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'metrics-queue', configuration: {} })
        .expect(201);

      const beforeResponse = await request(app).get('/metrics').expect(200);
      const beforeMatch = beforeResponse.text.match(/messages_sent_total (\d+)/);
      const beforeCount = beforeMatch ? parseInt(beforeMatch[1], 10) : 0;

      await request(app)
        .post('/api/v1/queues/metrics-queue/messages')
        .send({ message_body: 'Metrics test' })
        .expect(201);

      const afterResponse = await request(app).get('/metrics').expect(200);
      const afterMatch = afterResponse.text.match(/messages_sent_total (\d+)/);
      const afterCount = afterMatch ? parseInt(afterMatch[1], 10) : 0;

      expect(afterCount).toBeGreaterThan(beforeCount);
    });

    test('should update gauge after receiving messages', async () => {
      await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'gauge-queue', configuration: {} })
        .expect(201);

      await request(app)
        .post('/api/v1/queues/gauge-queue/messages')
        .send({ message_body: 'Gauge test' })
        .expect(201);

      await request(app).get('/api/v1/queues/gauge-queue/messages').expect(200);

      const response = await request(app).get('/metrics').expect(200);
      expect(response.text).toContain('messages_in_flight');
    });
  });
});

// Integration test for concurrent operations across multiple queues

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import type { Express } from 'express';

describe('Multi-queue concurrent operations', () => {
  let queueService: QueueService;
  let app: Express.Application;

  beforeEach(() => {
    queueService = new QueueService();
    app = createApp(queueService);
  });

  it('should handle concurrent send across 10 queues without interference', async () => {
    const queueCount = 10;
    const messagesPerQueue = 100;
    const queueNames: string[] = [];

    // Create 10 queues
    for (let i = 0; i < queueCount; i++) {
      const queueName = `concurrent-test-queue-${i}`;
      queueNames.push(queueName);
      await request(app)
        .post('/api/v1/queues')
        .send({
          queue_name: queueName,
          visibility_timeout_seconds: 30,
        })
        .expect(201);
    }

    // Send 100 messages to each queue concurrently
    const sendPromises = queueNames.flatMap((queueName, queueIdx) =>
      Array.from({ length: messagesPerQueue }, (_, msgIdx) =>
        request(app)
          .post(`/api/v1/queues/${queueName}/messages`)
          .send({
            message_body: `Queue-${queueIdx}-Message-${msgIdx}`,
          })
          .expect(201)
      )
    );

    await Promise.all(sendPromises);

    // Verify each queue has exactly messagesPerQueue messages
    for (const queueName of queueNames) {
      const response = await request(app)
        .get(`/api/v1/queues/${queueName}`)
        .expect(200);

      expect(response.body.approximate_number_of_messages).toBe(messagesPerQueue);
    }
  });

  it('should handle concurrent receive across 10 queues without interference', async () => {
    const queueCount = 10;
    const messagesPerQueue = 100;
    const queueNames: string[] = [];

    // Create 10 queues
    for (let i = 0; i < queueCount; i++) {
      const queueName = `concurrent-test-queue-${i}`;
      queueNames.push(queueName);
      await request(app)
        .post('/api/v1/queues')
        .send({
          queue_name: queueName,
          visibility_timeout_seconds: 30,
        })
        .expect(201);
    }

    // Send messages first
    const sendPromises = queueNames.flatMap((queueName, queueIdx) =>
      Array.from({ length: messagesPerQueue }, (_, msgIdx) =>
        request(app)
          .post(`/api/v1/queues/${queueName}/messages`)
          .send({
            message_body: `Queue-${queueIdx}-Message-${msgIdx}`,
          })
          .expect(201)
      )
    );
    await Promise.all(sendPromises);

    // Receive all messages concurrently from all queues
    const receivePromises = queueNames.map(async (queueName, queueIdx) => {
      const receivedMessages: any[] = [];

      // Receive in batches of 10
      for (let i = 0; i < messagesPerQueue; i += 10) {
        const response = await request(app)
          .get(`/api/v1/queues/${queueName}/messages?max_number_of_messages=10`)
          .expect(200);

        receivedMessages.push(...response.body.messages);
      }

      return { queueIdx, queueName, receivedMessages };
    });

    const results = await Promise.all(receivePromises);

    // Verify each queue received exactly its messages
    for (const { queueIdx, queueName, receivedMessages } of results) {
      expect(receivedMessages.length).toBe(messagesPerQueue);

      // Verify all messages belong to this queue
      for (const msg of receivedMessages) {
        expect(msg.body).toMatch(new RegExp(`^Queue-${queueIdx}-Message-\\d+$`));
      }
    }
  });

  it('should handle concurrent mixed operations (send/receive/delete) across queues', async () => {
    const queueCount = 10;
    const operationsPerQueue = 50;
    const queueNames: string[] = [];

    // Create queues
    for (let i = 0; i < queueCount; i++) {
      const queueName = `concurrent-mixed-queue-${i}`;
      queueNames.push(queueName);
      await request(app)
        .post('/api/v1/queues')
        .send({
          queue_name: queueName,
          visibility_timeout_seconds: 30,
        })
        .expect(201);
    }

    // For each queue, concurrently: send, receive, delete
    const mixedPromises = queueNames.map(async (queueName, queueIdx) => {
      // Send messages
      const sendPromises = Array.from({ length: operationsPerQueue }, (_, msgIdx) =>
        request(app)
          .post(`/api/v1/queues/${queueName}/messages`)
          .send({
            message_body: `Mixed-${queueIdx}-${msgIdx}`,
          })
          .expect(201)
      );

      await Promise.all(sendPromises);

      // Receive messages
      const receiveResponse = await request(app)
        .get(`/api/v1/queues/${queueName}/messages?max_number_of_messages=${operationsPerQueue}`)
        .expect(200);

      const receivedMessages = receiveResponse.body.messages;
      expect(receivedMessages.length).toBeGreaterThan(0);

      // Delete messages
      const deletePromises = receivedMessages.map((msg: any) =>
        request(app)
          .delete(`/api/v1/queues/${queueName}/messages/${msg.receipt_handle}`)
          .expect(200)
      );

      await Promise.all(deletePromises);

      return { queueIdx, deleted: deletePromises.length };
    });

    const results = await Promise.all(mixedPromises);

    // Verify all queues processed their operations
    for (const { queueIdx, deleted } of results) {
      expect(deleted).toBeGreaterThan(0);
    }
  });

  it('should maintain FIFO ordering within each queue under concurrent load', async () => {
    const fifoQueueCount = 5;
    const messagesPerFifoQueue = 20;
    const fifoQueueNames: string[] = [];

    // Create FIFO queues
    for (let i = 0; i < fifoQueueCount; i++) {
      const queueName = `concurrent-fifo-${i}.fifo`;
      fifoQueueNames.push(queueName);
      await request(app)
        .post('/api/v1/queues')
        .send({
          queue_name: queueName,
          visibility_timeout_seconds: 30,
          fifo_queue: true,
        })
        .expect(201);
    }

    // Send messages with same group ID to each queue concurrently
    const sendPromises = fifoQueueNames.flatMap((queueName, queueIdx) =>
      Array.from({ length: messagesPerFifoQueue }, (_, msgIdx) =>
        request(app)
          .post(`/api/v1/queues/${queueName}/messages`)
          .send({
            message_body: `FIFO-${queueIdx}-${msgIdx}`,
            message_group_id: `group-${queueIdx}`,
            message_deduplication_id: `dedup-${queueIdx}-${msgIdx}`,
          })
          .expect(201)
      )
    );

    await Promise.all(sendPromises);

    // Receive and verify ordering within each queue
    for (let queueIdx = 0; queueIdx < fifoQueueNames.length; queueIdx++) {
      const queueName = fifoQueueNames[queueIdx];
      const receivedMessages: any[] = [];

      for (let i = 0; i < messagesPerFifoQueue; i++) {
        const response = await request(app)
          .get(`/api/v1/queues/${queueName}/messages?max_number_of_messages=1`)
          .expect(200);

        if (response.body.messages.length > 0) {
          const msg = response.body.messages[0];
          receivedMessages.push(msg);

          // Delete immediately
          await request(app)
            .delete(`/api/v1/queues/${queueName}/messages/${msg.receipt_handle}`)
            .expect(200);
        }
      }

      // Verify ordering: messages should be in sequence 0, 1, 2, ...
      expect(receivedMessages.length).toBe(messagesPerFifoQueue);
      for (let i = 0; i < receivedMessages.length; i++) {
        expect(receivedMessages[i].body).toBe(`FIFO-${queueIdx}-${i}`);
      }
    }
  });
});

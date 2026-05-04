// Unit tests for QueueInstance edge cases

import { QueueInstance } from '../../src/services/QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core';
import type { QueueConfiguration } from '../../src/types/index.js';

describe('QueueInstance Edge Cases', () => {
  let queueInstance: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  const defaultConfig: QueueConfiguration = {
    queue_name: 'test-queue',
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 345600,
    max_message_size_bytes: 262144,
    fifo_queue: false,
  };

  beforeEach(() => {
    batchedQueue = new InMemoryBatchedQueue({ maxSize: 1000 });
    queueInstance = new QueueInstance(defaultConfig, batchedQueue);
  });

  afterEach(async () => {
    await queueInstance.shutdown();
  });

  describe('purge rate limiting', () => {
    it('should allow first purge', async () => {
      const response = await queueInstance.purgeQueue({});
      expect(response.success).toBe(true);
    });

    it('should reject second purge within 60 seconds', async () => {
      await queueInstance.purgeQueue({});

      await expect(queueInstance.purgeQueue({})).rejects.toThrow('Purge in progress');
    });

    it('should allow purge after 60 seconds', async () => {
      // First purge
      await queueInstance.purgeQueue({});

      // Mock Date.now() to return time 61 seconds later
      const originalDateNow = Date.now;
      const firstPurgeTime = originalDateNow();
      Date.now = () => firstPurgeTime + 61000;

      try {
        const response = await queueInstance.purgeQueue({});
        expect(response.success).toBe(true);
      } finally {
        Date.now = originalDateNow;
      }
    });
  });

  describe('receipt handle validation', () => {
    it('should reject delete with invalid receipt handle', async () => {
      await expect(
        queueInstance.deleteMessage({ receipt_handle: 'invalid-handle' })
      ).rejects.toThrow('Invalid receipt handle');
    });

    it('should reject changeMessageVisibility with invalid receipt handle', async () => {
      await expect(
        queueInstance.changeMessageVisibility({
          receipt_handle: 'invalid-handle',
          visibility_timeout: 60,
        })
      ).rejects.toThrow('Invalid receipt handle');
    });
  });

  describe('message size validation', () => {
    it('should reject message exceeding max size', async () => {
      const largeBody = 'x'.repeat(300000); // Exceeds default 262144 bytes

      await expect(
        queueInstance.sendMessage({
          queue_name: 'test-queue',
          message_body: largeBody,
        })
      ).rejects.toThrow('Message body exceeds max size');
    });
  });

  describe('FIFO validation', () => {
    it('should require message_group_id for FIFO queues', async () => {
      const fifoConfig = { ...defaultConfig, fifo_queue: true };
      const fifoBatchedQueue = new InMemoryBatchedQueue({ maxSize: 1000 });
      const fifoQueue = new QueueInstance(fifoConfig, fifoBatchedQueue);

      await expect(
        fifoQueue.sendMessage({
          queue_name: 'test-queue.fifo',
          message_body: 'test message',
        })
      ).rejects.toThrow('message_group_id is required for FIFO queues');

      await fifoQueue.shutdown();
    });
  });

  describe('shutdown during operations', () => {
    it('should reject sendMessage during shutdown', async () => {
      await queueInstance.shutdown();

      await expect(
        queueInstance.sendMessage({
          queue_name: 'test-queue',
          message_body: 'test message',
        })
      ).rejects.toThrow('Queue is shutting down');
    });
  });
});

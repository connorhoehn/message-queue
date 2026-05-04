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
    await queueInstance.shutdown(1000); // 1s timeout for unit tests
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

  describe('changeMessageVisibility edge cases', () => {
    it('should reject changeMessageVisibility with expired receipt handle', async () => {
      // Send and receive a message
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'test message',
      });

      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
      });

      const receiptHandle = receiveResponse.messages[0].receipt_handle!;

      // Delete the message (invalidates the receipt handle)
      await queueInstance.deleteMessage({ receipt_handle: receiptHandle });

      // Attempt to change visibility with the now-invalid handle
      await expect(
        queueInstance.changeMessageVisibility({
          receipt_handle: receiptHandle,
          visibility_timeout: 60,
        })
      ).rejects.toThrow('Invalid receipt handle');
    });

    it('should handle concurrent visibility timeout changes', async () => {
      // Send a message
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'test message',
      });

      // Receive it
      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
      });

      const receiptHandle = receiveResponse.messages[0].receipt_handle!;

      // First visibility change should succeed
      const firstChange = await queueInstance.changeMessageVisibility({
        receipt_handle: receiptHandle,
        visibility_timeout: 60,
      });
      expect(firstChange.success).toBe(true);

      // Second change with same handle should fail (handle was invalidated)
      await expect(
        queueInstance.changeMessageVisibility({
          receipt_handle: receiptHandle,
          visibility_timeout: 120,
        })
      ).rejects.toThrow('Invalid receipt handle');

      // Clean up: purge to avoid shutdown timeout
      await queueInstance.purgeQueue({});
    });

    it('should allow message re-receive after visibility timeout change', async () => {
      // Send a message
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'test message',
      });

      // Receive it with short visibility timeout
      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
        visibility_timeout: 1, // 1 second
      });

      expect(receiveResponse.messages.length).toBe(1);
      const receiptHandle = receiveResponse.messages[0].receipt_handle!;

      // Change visibility timeout to 0 (make immediately visible)
      await queueInstance.changeMessageVisibility({
        receipt_handle: receiptHandle,
        visibility_timeout: 0,
      });

      // Should be able to receive the message again immediately
      const secondReceive = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
      });

      expect(secondReceive.messages.length).toBe(1);
      expect(secondReceive.messages[0].body).toBe('test message');

      // Clean up: delete the message
      await queueInstance.deleteMessage({
        receipt_handle: secondReceive.messages[0].receipt_handle!,
      });
    });
  });

  describe('receipt handle lifecycle', () => {
    it('should reject double-delete with same receipt handle', async () => {
      // Send and receive a message
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'test message',
      });

      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
      });

      const receiptHandle = receiveResponse.messages[0].receipt_handle!;

      // First delete should succeed
      const firstDelete = await queueInstance.deleteMessage({ receipt_handle: receiptHandle });
      expect(firstDelete.success).toBe(true);

      // Second delete with same handle should fail
      await expect(
        queueInstance.deleteMessage({ receipt_handle: receiptHandle })
      ).rejects.toThrow('Invalid receipt handle');
    });

    it('should maintain separate receipt handles for different messages', async () => {
      // Send multiple messages
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'message 1',
      });
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'message 2',
      });

      // Receive both messages
      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 10,
      });

      expect(receiveResponse.messages.length).toBe(2);
      const handle1 = receiveResponse.messages[0].receipt_handle!;
      const handle2 = receiveResponse.messages[1].receipt_handle!;

      // Handles should be different
      expect(handle1).not.toBe(handle2);

      // Deleting one shouldn't affect the other
      await queueInstance.deleteMessage({ receipt_handle: handle1 });

      // Second message should still be deletable
      const secondDelete = await queueInstance.deleteMessage({ receipt_handle: handle2 });
      expect(secondDelete.success).toBe(true);
    });

    it('should clear all receipt handles on purge', async () => {
      // Send messages
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'message 1',
      });
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'message 2',
      });

      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 2,
      });

      const handle1 = receiveResponse.messages[0].receipt_handle!;

      // Purge the queue (this also clears receipt handles)
      await queueInstance.purgeQueue({});

      // Receipt handle should be invalid after purge
      await expect(
        queueInstance.deleteMessage({ receipt_handle: handle1 })
      ).rejects.toThrow('Invalid receipt handle');
    });
  });

  describe('concurrent operations', () => {
    it('should handle multiple concurrent sendMessage calls', async () => {
      // Send multiple messages concurrently
      const sends = Array.from({ length: 10 }, (_, i) =>
        queueInstance.sendMessage({
          queue_name: 'test-queue',
          message_body: `message ${i}`,
        })
      );

      const responses = await Promise.all(sends);

      // All should succeed
      expect(responses.length).toBe(10);
      responses.forEach((response) => {
        expect(response.message_id).toBeDefined();
      });

      // All messages should be in the queue
      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 10,
      });

      expect(receiveResponse.messages.length).toBe(10);

      // Clean up: delete all messages
      await Promise.all(
        receiveResponse.messages.map((msg) =>
          queueInstance.deleteMessage({ receipt_handle: msg.receipt_handle! })
        )
      );
    });

    it('should handle concurrent receiveMessage calls without duplication', async () => {
      // Send messages
      await Promise.all(
        Array.from({ length: 5 }, (_, i) =>
          queueInstance.sendMessage({
            queue_name: 'test-queue',
            message_body: `message ${i}`,
          })
        )
      );

      // Concurrent receives
      const receives = Array.from({ length: 5 }, () =>
        queueInstance.receiveMessage({
          queue_name: 'test-queue',
          max_number_of_messages: 1,
        })
      );

      const responses = await Promise.all(receives);

      // Count total messages received
      const totalReceived = responses.reduce((sum, r) => sum + r.messages.length, 0);
      expect(totalReceived).toBe(5);

      // Check for duplicates - collect all message IDs
      const messageIds = responses.flatMap((r) => r.messages.map((m) => m.message_id));
      const uniqueIds = new Set(messageIds);
      expect(uniqueIds.size).toBe(messageIds.length); // No duplicates

      // Clean up: delete all received messages
      const allMessages = responses.flatMap((r) => r.messages);
      await Promise.all(
        allMessages.map((msg) =>
          queueInstance.deleteMessage({ receipt_handle: msg.receipt_handle! })
        )
      );
    });
  });
});

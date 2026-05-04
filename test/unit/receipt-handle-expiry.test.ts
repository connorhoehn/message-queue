// Unit test: receipt handle expiry tracking and cleanup

import { QueueInstance } from '../../src/services/QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core';
import type { QueueConfiguration } from '../../src/types/index.js';
import type { InternalMessage } from '../../src/services/QueueInstance.js';

describe('Receipt Handle Expiry', () => {
  let queueInstance: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<InternalMessage>;

  const queueConfig: QueueConfiguration = {
    queue_name: 'test-queue',
    visibility_timeout_seconds: 1, // 1 second for faster tests
    message_retention_period_seconds: 3600,
    max_message_size_bytes: 262144,
    receive_wait_time_seconds: 0,
    delay_seconds: 0,
    fifo_queue: false,
    content_based_deduplication: false,
  };

  beforeEach(() => {
    batchedQueue = new InMemoryBatchedQueue<InternalMessage>();
    queueInstance = new QueueInstance(queueConfig, batchedQueue);
  });

  describe('Receipt handle expiry detection', () => {
    it('should detect and reject expired receipt handle on delete', async () => {
      // Send a message
      const sendResponse = await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'test message',
      });

      // Receive with short visibility timeout
      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
        visibility_timeout: 1, // 1 second
      });

      expect(receiveResponse.messages.length).toBe(1);
      const receiptHandle = receiveResponse.messages[0].receipt_handle;

      // Wait for visibility timeout to expire
      await new Promise((resolve) => setTimeout(resolve, 1200));

      // Attempt to delete with expired handle
      await expect(
        queueInstance.deleteMessage({
          queue_name: 'test-queue',
          receipt_handle: receiptHandle,
        })
      ).rejects.toThrow('Receipt handle expired');
    });

    it('should detect and reject expired receipt handle on visibility change', async () => {
      // Send a message
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'test message',
      });

      // Receive with short visibility timeout
      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
        visibility_timeout: 1,
      });

      const receiptHandle = receiveResponse.messages[0].receipt_handle;

      // Wait for expiry
      await new Promise((resolve) => setTimeout(resolve, 1200));

      // Attempt to change visibility with expired handle
      await expect(
        queueInstance.changeMessageVisibility({
          queue_name: 'test-queue',
          receipt_handle: receiptHandle,
          visibility_timeout: 30,
        })
      ).rejects.toThrow('Receipt handle expired');
    });

    it('should reject unknown receipt handle', async () => {
      // Attempt to delete with non-existent handle
      await expect(
        queueInstance.deleteMessage({
          queue_name: 'test-queue',
          receipt_handle: 'unknown-handle-12345',
        })
      ).rejects.toThrow('Invalid receipt handle');
    });
  });

  describe('Receipt handle cleanup', () => {
    it('should clean up expired receipt handles during recovery', async () => {
      // Send and receive a message
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'test message',
      });

      const receiveResponse1 = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
        visibility_timeout: 1,
      });

      const handle1 = receiveResponse1.messages[0].receipt_handle;

      // Wait for expiry
      await new Promise((resolve) => setTimeout(resolve, 1200));

      // Trigger recovery by receiving again
      const receiveResponse2 = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
      });

      // Message should be available again (recovered from expired lease)
      expect(receiveResponse2.messages.length).toBe(1);

      // Old receipt handle should be cleaned up (invalid)
      await expect(
        queueInstance.deleteMessage({
          queue_name: 'test-queue',
          receipt_handle: handle1,
        })
      ).rejects.toThrow('Invalid receipt handle');
    });

    it('should allow operations on non-expired receipt handles', async () => {
      // Send a message
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'test message',
      });

      // Receive with long visibility timeout
      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
        visibility_timeout: 30,
      });

      const receiptHandle = receiveResponse.messages[0].receipt_handle;

      // Should succeed immediately (not expired)
      await expect(
        queueInstance.deleteMessage({
          queue_name: 'test-queue',
          receipt_handle: receiptHandle,
        })
      ).resolves.toEqual({ success: true });
    });

    it('should increment receive count when lease expires and message is redelivered', async () => {
      // Send a message
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'test message',
      });

      // Receive with short visibility
      const receive1 = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
        visibility_timeout: 1,
      });

      expect(receive1.messages[0].approximate_receive_count).toBe(1);

      // Wait for expiry
      await new Promise((resolve) => setTimeout(resolve, 1200));

      // Receive again (should get same message with incremented count)
      const receive2 = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
      });

      expect(receive2.messages.length).toBe(1);
      expect(receive2.messages[0].approximate_receive_count).toBe(2);
    });
  });

  describe('Error message clarity', () => {
    it('should provide clear error for expired handle vs unknown handle', async () => {
      // Test unknown handle error
      try {
        await queueInstance.deleteMessage({
          queue_name: 'test-queue',
          receipt_handle: 'never-existed',
        });
        fail('Should have thrown');
      } catch (err) {
        expect((err as Error).message).toContain('Invalid receipt handle');
        expect((err as Error).message).toContain('does not exist or has expired');
      }

      // Test expired handle error
      await queueInstance.sendMessage({
        queue_name: 'test-queue',
        message_body: 'test',
      });

      const receiveResponse = await queueInstance.receiveMessage({
        queue_name: 'test-queue',
        max_number_of_messages: 1,
        visibility_timeout: 1,
      });

      await new Promise((resolve) => setTimeout(resolve, 1200));

      try {
        await queueInstance.deleteMessage({
          queue_name: 'test-queue',
          receipt_handle: receiveResponse.messages[0].receipt_handle,
        });
        fail('Should have thrown');
      } catch (err) {
        expect((err as Error).message).toContain('Receipt handle expired');
        expect((err as Error).message).toContain('visibility timeout has passed');
      }
    });
  });
});

// Unit tests for QueueInstance core functionality

import { QueueInstance } from '../QueueInstance.js';
import type { QueueConfiguration } from '../../types/index.js';

describe('QueueInstance', () => {
  let queueInstance: QueueInstance;
  let enqueuedEnvelopes: any[];
  let leasableItems: any[];
  let mockBatchedQueue: any;

  const defaultConfig: QueueConfiguration = {
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 345600,
    delay_seconds: 0,
    maximum_message_size_bytes: 262144,
    max_message_size_bytes: 262144,
    receive_wait_time_seconds: 0,
    fifo_queue: false,
    content_based_deduplication: false,
    max_inflight_messages: 120000,
  };

  beforeEach(() => {
    enqueuedEnvelopes = [];
    leasableItems = [];

    const mockInflight = new Map();
    const completedLeases = new Set();

    mockBatchedQueue = {
      pending: [],
      inflight: mockInflight,
      enqueueBatch: async (envelopes: any[]) => {
        enqueuedEnvelopes.push(...envelopes);
        return { failed: [] };
      },
      leaseBatch: async (_workerId: string, options: any) => {
        const batch = leasableItems.splice(0, options.maxMessages);
        const leases = batch.map((item: any) => {
          const leaseId = `lease-${Math.random().toString(36).slice(2)}`;
          const nowMs = options.nowMs ?? Date.now();
          const lease = {
            envelope: { body: item.body },
            attemptCount: item.attemptCount ?? 0,
            leaseId,
            leaseExpiresAtMs: nowMs + (options.durationMs ?? 30000),
          };
          mockInflight.set(leaseId, lease);
          return lease;
        });
        return leases;
      },
      ackBatch: async () => {},
      nackBatch: async (leases: any[]) => {
        // Remove from inflight and optionally add back to leasableItems
        for (const lease of leases) {
          mockInflight.delete(lease.leaseId);
        }
      },
      completeBatch: async (leases: any[]) => {
        // Remove from inflight permanently
        for (const lease of leases) {
          mockInflight.delete(lease.leaseId);
          completedLeases.add(lease.leaseId);
        }
      },
      pendingCount: () => leasableItems.length,
      inflightCount: () => mockInflight.size,
    };

    queueInstance = new QueueInstance(defaultConfig, mockBatchedQueue);
  });

  describe('sendMessage', () => {
    it('should send message with generated ID and timestamp', async () => {
      const result = await queueInstance.sendMessage({
        message_body: JSON.stringify({ test: 'data' }),
      });

      expect(result.message_id).toBeDefined();
      expect(result.md5_of_message_body).toBeDefined();
      expect(enqueuedEnvelopes).toHaveLength(1);
    });

    it('should handle message attributes', async () => {
      const result = await queueInstance.sendMessage({
        message_body: 'test',
        message_attributes: {
          attr1: { DataType: 'String', StringValue: 'value1' },
        },
      });

      expect(result.message_id).toBeDefined();
      expect(enqueuedEnvelopes).toHaveLength(1);
    });

    it('should handle delay_seconds by storing in delayed queue', async () => {
      const result = await queueInstance.sendMessage({
        message_body: 'delayed',
        delay_seconds: 60,
      });

      expect(result.message_id).toBeDefined();
      expect(enqueuedEnvelopes).toHaveLength(0);
    });

    it('should handle FIFO queue with message_group_id', async () => {
      const fifoConfig = { ...defaultConfig, fifo_queue: true };
      const fifoQueue = new QueueInstance(fifoConfig, mockBatchedQueue);

      const result = await fifoQueue.sendMessage({
        message_body: 'fifo-message',
        message_group_id: 'group-1',
        message_deduplication_id: 'dedup-1',
      });

      expect(result.message_id).toBeDefined();
      expect(result.sequence_number).toBeDefined();
      expect(enqueuedEnvelopes).toHaveLength(1);
      expect(enqueuedEnvelopes[0].groupId).toBe('group-1');
    });
  });

  describe('receiveMessage', () => {
    it('should receive message with visibility timeout', async () => {
      leasableItems.push({
        body: {
          message_id: 'msg-1',
          body: 'test body',
          attributes: {},
          system_attributes: {},
          md5_of_body: 'd41d8cd98f00b204e9800998ecf8427e',
          sent_timestamp: new Date().toISOString(),
          approximate_receive_count: 0,
        },
        attemptCount: 0,
      });

      const result = await queueInstance.receiveMessage({
        max_number_of_messages: 1,
        visibility_timeout: 30,
      });

      expect(result.messages).toHaveLength(1);
      expect(result.messages![0].body).toBe('test body');
      expect(result.messages![0].receipt_handle).toBeDefined();
    });

    it('should return empty when no messages available', async () => {
      const result = await queueInstance.receiveMessage({
        max_number_of_messages: 1,
      });

      expect(result.messages).toEqual([]);
    });

    it('should respect max_number_of_messages', async () => {
      for (let i = 0; i < 5; i++) {
        leasableItems.push({
          body: {
            message_id: `msg-${i}`,
            body: `body-${i}`,
            attributes: {},
            system_attributes: {},
            md5_of_body: 'd41d8cd98f00b204e9800998ecf8427e',
            sent_timestamp: new Date().toISOString(),
            approximate_receive_count: 0,
          },
          attemptCount: 0,
        });
      }

      const result = await queueInstance.receiveMessage({
        max_number_of_messages: 3,
      });

      expect(result.messages).toHaveLength(3);
    });
  });

  describe('deleteMessage', () => {
    it('should delete message by receipt handle', async () => {
      leasableItems.push({
        body: {
          message_id: 'msg-1',
          body: 'test',
          attributes: {},
          system_attributes: {},
          md5_of_body: 'd41d8cd98f00b204e9800998ecf8427e',
          sent_timestamp: new Date().toISOString(),
          approximate_receive_count: 0,
        },
        attemptCount: 0,
      });

      const receiveResult = await queueInstance.receiveMessage({
        max_number_of_messages: 1,
      });
      const receiptHandle = receiveResult.messages![0].receipt_handle;

      const deleteResult = await queueInstance.deleteMessage({
        receipt_handle: receiptHandle,
      });

      expect(deleteResult).toEqual({ success: true });
    });

    it('should reject invalid receipt handle', async () => {
      await expect(
        queueInstance.deleteMessage({ receipt_handle: 'invalid-handle' })
      ).rejects.toThrow('Invalid receipt handle');
    });

    it('should reject receipt handle after message already deleted', async () => {
      leasableItems.push({
        body: {
          message_id: 'msg-1',
          body: 'test',
          attributes: {},
          system_attributes: {},
          md5_of_body: 'd41d8cd98f00b204e9800998ecf8427e',
          sent_timestamp: new Date().toISOString(),
          approximate_receive_count: 0,
        },
        attemptCount: 0,
      });

      const receiveResult = await queueInstance.receiveMessage({
        max_number_of_messages: 1,
      });
      const receiptHandle = receiveResult.messages![0].receipt_handle;

      // Delete once
      await queueInstance.deleteMessage({ receipt_handle: receiptHandle });

      // Attempt to delete again with same receipt handle
      await expect(
        queueInstance.deleteMessage({ receipt_handle: receiptHandle })
      ).rejects.toThrow('Invalid receipt handle');
    });
  });

  describe('changeMessageVisibility', () => {
    it('should change visibility timeout for valid receipt handle', async () => {
      leasableItems.push({
        body: {
          message_id: 'msg-1',
          body: 'test',
          attributes: {},
          system_attributes: {},
          md5_of_body: 'd41d8cd98f00b204e9800998ecf8427e',
          sent_timestamp: new Date().toISOString(),
          approximate_receive_count: 0,
        },
        attemptCount: 0,
      });

      const receiveResult = await queueInstance.receiveMessage({
        max_number_of_messages: 1,
      });
      const receiptHandle = receiveResult.messages![0].receipt_handle;

      const result = await queueInstance.changeMessageVisibility({
        receipt_handle: receiptHandle,
        visibility_timeout: 60,
      });

      expect(result.success).toBe(true);
    });

    it('should reject invalid receipt handle for visibility change', async () => {
      await expect(
        queueInstance.changeMessageVisibility({
          receipt_handle: 'invalid-handle',
          visibility_timeout: 60,
        })
      ).rejects.toThrow('Invalid receipt handle');
    });

    it('should handle concurrent visibility changes on same message', async () => {
      leasableItems.push({
        body: {
          message_id: 'msg-1',
          body: 'test',
          attributes: {},
          system_attributes: {},
          md5_of_body: 'd41d8cd98f00b204e9800998ecf8427e',
          sent_timestamp: new Date().toISOString(),
          approximate_receive_count: 0,
        },
        attemptCount: 0,
      });

      const receiveResult = await queueInstance.receiveMessage({
        max_number_of_messages: 1,
      });
      const receiptHandle = receiveResult.messages![0].receipt_handle;

      // First visibility change
      const result1 = await queueInstance.changeMessageVisibility({
        receipt_handle: receiptHandle,
        visibility_timeout: 60,
      });
      expect(result1.success).toBe(true);

      // Second visibility change with original receipt handle should fail
      // (receipt handle is invalidated after first change)
      await expect(
        queueInstance.changeMessageVisibility({
          receipt_handle: receiptHandle,
          visibility_timeout: 120,
        })
      ).rejects.toThrow('Invalid receipt handle');
    });
  });

  describe('getQueueAttributes', () => {
    it('should return queue configuration attributes', async () => {
      const result = await queueInstance.getQueueAttributes({});

      expect(result.attributes).toBeDefined();
      expect(result.attributes!.VisibilityTimeout).toBe('30');
      expect(result.attributes!.MessageRetentionPeriod).toBe('345600');
      expect(result.attributes!.MaximumMessageSize).toBe('262144');
      expect(result.attributes!.ApproximateNumberOfMessages).toBeDefined();
    });
  });

  describe('purgeQueue', () => {
    it('should reset purge timestamp', async () => {
      const result = await queueInstance.purgeQueue({});
      expect(result.success).toBe(true);
    });

    it('should reject second purge within 60s window', async () => {
      await queueInstance.purgeQueue({});
      await expect(queueInstance.purgeQueue({})).rejects.toThrow('Purge in progress');
    });

    it('should allow purge after 60s window', async () => {
      // First purge
      const result1 = await queueInstance.purgeQueue({});
      expect(result1.success).toBe(true);

      // Manually advance the lastPurgeTimestamp by manipulating time
      // Use setTimeout to test the actual elapsed time check
      const originalNow = Date.now;
      Date.now = () => originalNow() + 61000;

      // Second purge should succeed
      const result2 = await queueInstance.purgeQueue({});
      expect(result2.success).toBe(true);

      // Restore
      Date.now = originalNow;
    });

    it('should clear all receipt handles after purge', async () => {
      // Send and receive a message to create a receipt handle
      await queueInstance.sendMessage({ message_body: 'test' });
      leasableItems.push({
        body: {
          message_id: 'msg-1',
          body: 'test',
          attributes: {},
          system_attributes: {},
          approximate_receive_count: 0,
        },
      });
      const receiveResult = await queueInstance.receiveMessage({ max_messages: 1 });
      const receiptHandle = receiveResult.messages![0].receipt_handle;

      // Purge the queue
      await queueInstance.purgeQueue({});

      // Receipt handle should now be invalid
      await expect(
        queueInstance.deleteMessage({ receipt_handle: receiptHandle })
      ).rejects.toThrow('Invalid receipt handle');
    });

    it('should handle messages sent during purge', async () => {
      // Set up initial messages
      await queueInstance.sendMessage({ message_body: 'msg1' });
      await queueInstance.sendMessage({ message_body: 'msg2' });

      // Start purge (which drains the queue)
      await queueInstance.purgeQueue({});

      // Send a new message after purge starts
      await queueInstance.sendMessage({ message_body: 'msg3' });

      // The new message should be enqueued (not lost)
      expect(enqueuedEnvelopes.length).toBeGreaterThan(0);
      const lastEnqueued = enqueuedEnvelopes[enqueuedEnvelopes.length - 1];
      expect(lastEnqueued.body.body).toBe('msg3');
    });
  });

  describe('getConfig', () => {
    it('should return queue configuration', () => {
      const config = queueInstance.getConfig();
      expect(config).toEqual(defaultConfig);
    });
  });

  describe('deleteExpiredMessages', () => {
    it('should return 0 when no expired messages', () => {
      const count = queueInstance.deleteExpiredMessages(345600000);
      expect(count).toBe(0);
    });
  });
});

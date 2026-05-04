// Unit tests for QueueInstance core functionality
// Note: QueueInstance is extensively tested via integration tests in test/integration/

import { QueueInstance } from '../QueueInstance.js';
import type { BatchedQueue, Envelope } from 'distributed-core';
import type { QueueConfiguration } from '../../types/index.js';

describe('QueueInstance', () => {
  let queueInstance: QueueInstance;
  let mockBatchedQueue: BatchedQueue<any>;
  let enqueuedMessages: Envelope<any>[];
  let dequeuedMessages: Envelope<any>[];

  const defaultConfig: QueueConfiguration = {
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 345600,
    delay_seconds: 0,
    maximum_message_size_bytes: 262144,
    max_message_size_bytes: 262144,
    receive_wait_time_seconds: 0,
    fifo_queue: false,
    content_based_deduplication: false,
  };

  beforeEach(() => {
    enqueuedMessages = [];
    dequeuedMessages = [];

    mockBatchedQueue = {
      enqueueBatch: async (envelopes: Envelope<any>[]) => {
        enqueuedMessages.push(...envelopes);
      },
      leaseBatch: async (workerId: string, options: any) => {
        const batch = dequeuedMessages.splice(0, options.maxMessages);
        return batch.map((env) => ({
          release: async () => {},
          extend: async (newDurationMs: number) => {},
          delete: async () => {},
          payload: env.payload,
        }));
      },
    } as any;

    queueInstance = new QueueInstance(defaultConfig, mockBatchedQueue);
  });

  describe('sendMessage', () => {
    it('should send message with generated ID and timestamp', async () => {
      const result = await queueInstance.sendMessage({
        message_body: JSON.stringify({ test: 'data' }),
      });

      expect(result.message_id).toBeDefined();
      expect(result.md5_of_body).toBeDefined();
      expect(enqueuedMessages).toHaveLength(1);
      expect(enqueuedMessages[0].payload.body).toBe(JSON.stringify({ test: 'data' }));
    });

    it('should handle message attributes', async () => {
      const result = await queueInstance.sendMessage({
        message_body: 'test',
        message_attributes: {
          attr1: { DataType: 'String', StringValue: 'value1' },
          attr2: { DataType: 'Number', StringValue: '42' },
        },
      });

      expect(result.message_id).toBeDefined();
      expect(enqueuedMessages[0].payload.attributes).toEqual({
        attr1: 'value1',
        attr2: '42',
      });
    });

    it('should handle delay_seconds by storing in delayed queue', async () => {
      const result = await queueInstance.sendMessage({
        message_body: 'delayed',
        delay_seconds: 60,
      });

      expect(result.message_id).toBeDefined();
      // Message goes to delayed store, not immediate queue
      expect(enqueuedMessages).toHaveLength(0);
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
      expect(enqueuedMessages[0].payload.message_group_id).toBe('group-1');
    });
  });

  describe('receiveMessage', () => {
    it('should receive message with visibility timeout', async () => {
      // Setup: add message to mock dequeue
      dequeuedMessages.push({
        payload: {
          message_id: 'msg-1',
          body: 'test body',
          attributes: {},
          system_attributes: {},
          md5_of_body: 'd41d8cd98f00b204e9800998ecf8427e',
          sent_timestamp: new Date().toISOString(),
          approximate_receive_count: 0,
        },
        metadata: {},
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
      // Add 5 messages
      for (let i = 0; i < 5; i++) {
        dequeuedMessages.push({
          payload: {
            message_id: `msg-${i}`,
            body: `body-${i}`,
            attributes: {},
            system_attributes: {},
            md5_of_body: 'd41d8cd98f00b204e9800998ecf8427e',
            sent_timestamp: new Date().toISOString(),
            approximate_receive_count: 0,
          },
          metadata: {},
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
      // Setup: receive a message first
      dequeuedMessages.push({
        payload: {
          message_id: 'msg-1',
          body: 'test',
          attributes: {},
          system_attributes: {},
          md5_of_body: 'd41d8cd98f00b204e9800998ecf8427e',
          sent_timestamp: new Date().toISOString(),
          approximate_receive_count: 0,
        },
        metadata: {},
      });

      const receiveResult = await queueInstance.receiveMessage({
        max_number_of_messages: 1,
      });
      const receiptHandle = receiveResult.messages![0].receipt_handle;

      const deleteResult = await queueInstance.deleteMessage({
        receipt_handle: receiptHandle,
      });

      expect(deleteResult).toEqual({});
    });
  });

  describe('getQueueAttributes', () => {
    it('should return queue configuration attributes', async () => {
      const result = await queueInstance.getQueueAttributes({});

      expect(result.attributes).toBeDefined();
      expect(result.attributes!.VisibilityTimeout).toBe('30');
      expect(result.attributes!.MessageRetentionPeriod).toBe('345600');
      expect(result.attributes!.DelaySeconds).toBe('0');
      expect(result.attributes!.FifoQueue).toBe('false');
    });
  });

  describe('purgeQueue', () => {
    it('should reset purge timestamp', async () => {
      const result = await queueInstance.purgeQueue({});

      expect(result.success).toBe(true);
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

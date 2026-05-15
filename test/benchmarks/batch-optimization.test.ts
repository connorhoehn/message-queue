/**
 * Benchmark: verify batch send optimization reduces enqueueBatch calls
 */

import { jest } from '@jest/globals';
import { QueueInstance } from '../../src/services/QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration, SendMessageBatchRequest } from '../../src/types/index.js';
import type { InternalMessage } from '../../src/services/QueueInstance.js';

describe('Batch Send Optimization', () => {
  let queueInstance: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<InternalMessage>;

  const queueConfig: QueueConfiguration = {
    queue_name: 'optimization-queue',
    visibility_timeout_seconds: 30,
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

  it('should call enqueueBatch once for N messages (not N times)', async () => {
    const batchSize = 50;
    const entries = Array.from({ length: batchSize }, (_, i) => ({
      id: `msg-${i}`,
      message_body: `Message ${i}`,
    }));

    // Spy on enqueueBatch to count calls
    const enqueueSpy = jest.spyOn(batchedQueue, 'enqueueBatch');

    const result = await queueInstance.sendMessageBatch({
      queue_name: 'optimization-queue',
      entries,
    });

    expect(result.successful.length).toBe(batchSize);
    expect(result.failed.length).toBe(0);

    // Should call enqueueBatch exactly once for all 50 messages
    expect(enqueueSpy).toHaveBeenCalledTimes(1);
    expect(enqueueSpy.mock.calls[0][0]).toHaveLength(batchSize);

    enqueueSpy.mockRestore();
  });

  it('should handle mixed delayed and immediate messages efficiently', async () => {
    const entries = [
      { id: '1', message_body: 'Immediate 1' },
      { id: '2', message_body: 'Delayed 1', delay_seconds: 10 },
      { id: '3', message_body: 'Immediate 2' },
      { id: '4', message_body: 'Delayed 2', delay_seconds: 5 },
      { id: '5', message_body: 'Immediate 3' },
    ];

    const enqueueSpy = jest.spyOn(batchedQueue, 'enqueueBatch');

    const result = await queueInstance.sendMessageBatch({
      queue_name: 'optimization-queue',
      entries,
    });

    expect(result.successful.length).toBe(5);
    expect(result.failed.length).toBe(0);

    // Should call enqueueBatch once with only the 3 immediate messages
    expect(enqueueSpy).toHaveBeenCalledTimes(1);
    expect(enqueueSpy.mock.calls[0][0]).toHaveLength(3);

    enqueueSpy.mockRestore();
  });

  it('should batch-validate and fail invalid messages without calling enqueueBatch', async () => {
    const entries = [
      { id: '1', message_body: 'Valid message' },
      { id: '2', message_body: 'a'.repeat(300000) }, // Too large
      { id: '3', message_body: 'Another valid message' },
    ];

    const enqueueSpy = jest.spyOn(batchedQueue, 'enqueueBatch');

    const result = await queueInstance.sendMessageBatch({
      queue_name: 'optimization-queue',
      entries,
    });

    expect(result.successful.length).toBe(2);
    expect(result.failed.length).toBe(1);
    expect(result.failed[0].id).toBe('2');
    expect(result.failed[0].code).toBe('MessageTooLarge');

    // Should call enqueueBatch once with only the 2 valid messages
    expect(enqueueSpy).toHaveBeenCalledTimes(1);
    expect(enqueueSpy.mock.calls[0][0]).toHaveLength(2);

    enqueueSpy.mockRestore();
  });

  it('should call enqueueBatch with correct envelope structure', async () => {
    const entries = [
      { id: '1', message_body: 'Message 1' },
      { id: '2', message_body: 'Message 2' },
      { id: '3', message_body: 'Message 3' },
    ];

    const enqueueSpy = jest.spyOn(batchedQueue, 'enqueueBatch');

    const result = await queueInstance.sendMessageBatch({
      queue_name: 'optimization-queue',
      entries,
    });

    expect(result.successful.length).toBe(3);

    // Verify enqueueBatch was called once with 3 envelopes
    expect(enqueueSpy).toHaveBeenCalledTimes(1);
    const envelopes = enqueueSpy.mock.calls[0][0];
    expect(envelopes).toHaveLength(3);

    // Verify envelope structure
    expect(envelopes[0]).toMatchObject({
      body: expect.objectContaining({
        message_id: expect.any(String),
        body: 'Message 1',
        approximate_receive_count: 0,
      }),
      attemptCount: 0,
      enqueuedAtMs: expect.any(Number),
    });

    enqueueSpy.mockRestore();
  });
});

import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';

describe('changeMessageVisibility', () => {
  let queue: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  let config: QueueConfiguration;

  beforeEach(() => {
    config = {
      queue_name: 'test-visibility-change',
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      max_inflight_messages: 120000,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      fifo_queue: false,
      content_based_deduplication: false,
    };
    batchedQueue = new InMemoryBatchedQueue();
    queue = new QueueInstance(config, batchedQueue);
  });

  afterEach(async () => {
    await queue.shutdown();
  });

  it('should return new receipt handle after visibility change', async () => {
    // Send and receive a message
    await queue.sendMessage({
      queue_name: 'test-visibility-change',
      message_body: 'test message',
    });

    const result = await queue.receiveMessage({
      queue_name: 'test-visibility-change',
      max_number_of_messages: 1,
    });

    expect(result.messages).toHaveLength(1);
    const originalReceiptHandle = result.messages[0].receipt_handle;

    // Change visibility timeout
    const changeResult = await queue.changeMessageVisibility({
      queue_name: 'test-visibility-change',
      receipt_handle: originalReceiptHandle,
      visibility_timeout: 60,
    });

    expect(changeResult.success).toBe(true);
    expect(changeResult.new_receipt_handle).toBeDefined();
    expect(changeResult.new_receipt_handle).not.toBe(originalReceiptHandle);
  });

  it('should allow deleting message with new receipt handle', async () => {
    // Send and receive
    await queue.sendMessage({
      queue_name: 'test-visibility-change',
      message_body: 'test message',
    });

    const result = await queue.receiveMessage({
      queue_name: 'test-visibility-change',
      max_number_of_messages: 1,
    });

    const originalReceiptHandle = result.messages[0].receipt_handle;

    // Change visibility
    const changeResult = await queue.changeMessageVisibility({
      queue_name: 'test-visibility-change',
      receipt_handle: originalReceiptHandle,
      visibility_timeout: 60,
    });

    expect(changeResult.new_receipt_handle).toBeDefined();

    // Delete with new receipt handle
    await expect(
      queue.deleteMessage({
        queue_name: 'test-visibility-change',
        receipt_handle: changeResult.new_receipt_handle!,
      })
    ).resolves.toEqual({ success: true });

    // Queue should be empty
    const bq = batchedQueue as any;
    expect(bq.inflightCount()).toBe(0);
    expect(bq.pendingCount()).toBe(0);
  });

  it('should fail to delete with old receipt handle after visibility change', async () => {
    // Send and receive
    await queue.sendMessage({
      queue_name: 'test-visibility-change',
      message_body: 'test message',
    });

    const result = await queue.receiveMessage({
      queue_name: 'test-visibility-change',
      max_number_of_messages: 1,
    });

    const originalReceiptHandle = result.messages[0].receipt_handle;

    // Change visibility
    await queue.changeMessageVisibility({
      queue_name: 'test-visibility-change',
      receipt_handle: originalReceiptHandle,
      visibility_timeout: 60,
    });

    // Try to delete with old receipt handle - should fail
    await expect(
      queue.deleteMessage({
        queue_name: 'test-visibility-change',
        receipt_handle: originalReceiptHandle,
      })
    ).rejects.toThrow('Invalid receipt handle');
  });

  it('should allow extending visibility multiple times with updated receipt handles', async () => {
    // Send and receive
    await queue.sendMessage({
      queue_name: 'test-visibility-change',
      message_body: 'test message',
    });

    let result = await queue.receiveMessage({
      queue_name: 'test-visibility-change',
      max_number_of_messages: 1,
    });

    let currentReceiptHandle = result.messages[0].receipt_handle;

    // Extend visibility 3 times
    for (let i = 0; i < 3; i++) {
      const changeResult = await queue.changeMessageVisibility({
        queue_name: 'test-visibility-change',
        receipt_handle: currentReceiptHandle,
        visibility_timeout: 60,
      });

      expect(changeResult.success).toBe(true);
      expect(changeResult.new_receipt_handle).toBeDefined();
      expect(changeResult.new_receipt_handle).not.toBe(currentReceiptHandle);

      currentReceiptHandle = changeResult.new_receipt_handle!;
    }

    // Final delete with the latest receipt handle
    await expect(
      queue.deleteMessage({
        queue_name: 'test-visibility-change',
        receipt_handle: currentReceiptHandle,
      })
    ).resolves.toEqual({ success: true });
  });

  it('should fail with invalid receipt handle', async () => {
    await expect(
      queue.changeMessageVisibility({
        queue_name: 'test-visibility-change',
        receipt_handle: 'invalid-handle',
        visibility_timeout: 60,
      })
    ).rejects.toThrow('Invalid receipt handle');
  });
});

import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';

describe('Receipt handle expiry tracking', () => {
  let queue: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  let config: QueueConfiguration;

  beforeEach(() => {
    config = {
      queue_name: 'test-receipt-expiry',
      visibility_timeout_seconds: 2,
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

  it('should reject expired receipt handle on delete with clear error message', async () => {
    await queue.sendMessage({
      queue_name: 'test-receipt-expiry',
      message_body: 'test message',
    });

    const result = await queue.receiveMessage({
      queue_name: 'test-receipt-expiry',
      max_number_of_messages: 1,
    });

    const receiptHandle = result.messages[0].receipt_handle;

    // Wait for visibility timeout to expire (but not long enough for sweep to clean up)
    await new Promise((resolve) => setTimeout(resolve, 2100));

    // Try to delete with expired handle
    await expect(
      queue.deleteMessage({
        queue_name: 'test-receipt-expiry',
        receipt_handle: receiptHandle,
      })
    ).rejects.toThrow('Receipt handle has expired');
  });

  it('should reject expired receipt handle on changeMessageVisibility', async () => {
    await queue.sendMessage({
      queue_name: 'test-receipt-expiry',
      message_body: 'test message',
    });

    const result = await queue.receiveMessage({
      queue_name: 'test-receipt-expiry',
      max_number_of_messages: 1,
    });

    const receiptHandle = result.messages[0].receipt_handle;

    // Wait for visibility timeout to expire (but not long enough for sweep to clean up)
    await new Promise((resolve) => setTimeout(resolve, 2100));

    // Try to change visibility with expired handle
    await expect(
      queue.changeMessageVisibility({
        queue_name: 'test-receipt-expiry',
        receipt_handle: receiptHandle,
        visibility_timeout: 60,
      })
    ).rejects.toThrow('Receipt handle has expired');
  });

  it('should distinguish unknown handle from expired handle on delete', async () => {
    // Unknown handle
    await expect(
      queue.deleteMessage({
        queue_name: 'test-receipt-expiry',
        receipt_handle: 'unknown-handle',
      })
    ).rejects.toThrow('Invalid receipt handle');

    // Now create and expire a handle
    await queue.sendMessage({
      queue_name: 'test-receipt-expiry',
      message_body: 'test message',
    });

    const result = await queue.receiveMessage({
      queue_name: 'test-receipt-expiry',
      max_number_of_messages: 1,
    });

    const receiptHandle = result.messages[0].receipt_handle;
    await new Promise((resolve) => setTimeout(resolve, 2100));

    // Expired handle - different error message
    await expect(
      queue.deleteMessage({
        queue_name: 'test-receipt-expiry',
        receipt_handle: receiptHandle,
      })
    ).rejects.toThrow('Receipt handle has expired');
  });

  it('should clean up expired receipt handles on access', async () => {
    await queue.sendMessage({
      queue_name: 'test-receipt-expiry',
      message_body: 'test message',
    });

    const result = await queue.receiveMessage({
      queue_name: 'test-receipt-expiry',
      max_number_of_messages: 1,
    });

    const receiptHandle = result.messages[0].receipt_handle;

    // Wait for visibility timeout to expire
    await new Promise((resolve) => setTimeout(resolve, 3000));

    // First access should return "expired" error and clean up the handle
    await expect(
      queue.deleteMessage({
        queue_name: 'test-receipt-expiry',
        receipt_handle: receiptHandle,
      })
    ).rejects.toThrow('Receipt handle has expired');

    // Second access should return "invalid" error (handle was cleaned up)
    await expect(
      queue.deleteMessage({
        queue_name: 'test-receipt-expiry',
        receipt_handle: receiptHandle,
      })
    ).rejects.toThrow('Invalid receipt handle');
  });

  it('should allow delete before expiry', async () => {
    await queue.sendMessage({
      queue_name: 'test-receipt-expiry',
      message_body: 'test message',
    });

    const result = await queue.receiveMessage({
      queue_name: 'test-receipt-expiry',
      max_number_of_messages: 1,
    });

    const receiptHandle = result.messages[0].receipt_handle;

    // Delete immediately (before expiry)
    await expect(
      queue.deleteMessage({
        queue_name: 'test-receipt-expiry',
        receipt_handle: receiptHandle,
      })
    ).resolves.toEqual({ success: true });
  });

  it('should allow changeMessageVisibility before expiry', async () => {
    await queue.sendMessage({
      queue_name: 'test-receipt-expiry',
      message_body: 'test message',
    });

    const result = await queue.receiveMessage({
      queue_name: 'test-receipt-expiry',
      max_number_of_messages: 1,
    });

    const receiptHandle = result.messages[0].receipt_handle;

    // Change visibility immediately (before expiry)
    const changeResult = await queue.changeMessageVisibility({
      queue_name: 'test-receipt-expiry',
      receipt_handle: receiptHandle,
      visibility_timeout: 60,
    });

    expect(changeResult.success).toBe(true);
    expect(changeResult.new_receipt_handle).toBeDefined();
  });
});

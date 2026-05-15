// Receipt handle expiry tracking tests

import { QueueService } from '../../src/services/QueueService.js';

describe('Receipt Handle Expiry', () => {
  let queueService: QueueService;

  beforeEach(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: 'receipt-test',
      configuration: { visibility_timeout_seconds: 2 }, // Short timeout for testing
    });
  });

  afterEach(async () => {
    await queueService.deleteQueue({ queue_name: 'receipt-test' });
  });

  it('should reject deleteMessage with expired receipt handle', async () => {
    // Send and receive message
    await queueService.sendMessage({
      queue_name: 'receipt-test',
      message_body: 'test message',
    });

    const receiveResp = await queueService.receiveMessage({
      queue_name: 'receipt-test',
      max_number_of_messages: 1,
    });

    const receiptHandle = receiveResp.messages[0].receipt_handle;

    // Wait for visibility timeout to expire (2s + buffer)
    await new Promise((resolve) => setTimeout(resolve, 2500));

    // Try to delete with expired handle
    await expect(
      queueService.deleteMessage({
        queue_name: 'receipt-test',
        receipt_handle: receiptHandle,
      })
    ).rejects.toThrow('Receipt handle has expired');
  });

  it('should reject changeMessageVisibility with expired receipt handle', async () => {
    await queueService.sendMessage({
      queue_name: 'receipt-test',
      message_body: 'test message',
    });

    const receiveResp = await queueService.receiveMessage({
      queue_name: 'receipt-test',
      max_number_of_messages: 1,
    });

    const receiptHandle = receiveResp.messages[0].receipt_handle;

    // Wait for visibility timeout to expire
    await new Promise((resolve) => setTimeout(resolve, 2500));

    // Try to change visibility with expired handle
    await expect(
      queueService.changeMessageVisibility({
        queue_name: 'receipt-test',
        receipt_handle: receiptHandle,
        visibility_timeout: 10,
      })
    ).rejects.toThrow('Receipt handle has expired');
  });

  it('should clean up expired receipt handles during recovery', async () => {
    // Send multiple messages
    for (let i = 0; i < 5; i++) {
      await queueService.sendMessage({
        queue_name: 'receipt-test',
        message_body: `message ${i}`,
      });
    }

    // Receive all messages
    const receiveResp = await queueService.receiveMessage({
      queue_name: 'receipt-test',
      max_number_of_messages: 5,
    });

    expect(receiveResp.messages).toHaveLength(5);

    // Wait for visibility timeout to expire
    await new Promise((resolve) => setTimeout(resolve, 2500));

    // Trigger recovery by receiving again (receiveMessage calls recoverExpiredLeases)
    await queueService.receiveMessage({
      queue_name: 'receipt-test',
      max_number_of_messages: 5,
    });

    // All previous receipt handles should now be invalid (cleaned up)
    for (const msg of receiveResp.messages) {
      await expect(
        queueService.deleteMessage({
          queue_name: 'receipt-test',
          receipt_handle: msg.receipt_handle,
        })
      ).rejects.toThrow(); // Should throw either 'Invalid' or 'expired'
    }
  });

  it('should allow deleteMessage with valid non-expired receipt handle', async () => {
    await queueService.sendMessage({
      queue_name: 'receipt-test',
      message_body: 'test message',
    });

    const receiveResp = await queueService.receiveMessage({
      queue_name: 'receipt-test',
      max_number_of_messages: 1,
    });

    const receiptHandle = receiveResp.messages[0].receipt_handle;

    // Delete immediately (within visibility timeout)
    await expect(
      queueService.deleteMessage({
        queue_name: 'receipt-test',
        receipt_handle: receiptHandle,
      })
    ).resolves.toEqual({ success: true });
  });

  it('should distinguish between unknown and expired receipt handles', async () => {
    await queueService.sendMessage({
      queue_name: 'receipt-test',
      message_body: 'test message',
    });

    const receiveResp = await queueService.receiveMessage({
      queue_name: 'receipt-test',
      max_number_of_messages: 1,
    });

    const receiptHandle = receiveResp.messages[0].receipt_handle;

    // Test with completely unknown handle
    await expect(
      queueService.deleteMessage({
        queue_name: 'receipt-test',
        receipt_handle: 'fake-handle-12345',
      })
    ).rejects.toThrow('Invalid receipt handle');

    // Wait for handle to expire
    await new Promise((resolve) => setTimeout(resolve, 2500));

    // Test with expired handle
    await expect(
      queueService.deleteMessage({
        queue_name: 'receipt-test',
        receipt_handle: receiptHandle,
      })
    ).rejects.toThrow('Receipt handle has expired');
  });
});

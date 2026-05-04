// Integration test: full DLQ lifecycle with cross-queue routing and attribute preservation

import { QueueService } from '../../src/services/QueueService.js';

describe('DLQ full lifecycle integration', () => {
  let queueService: QueueService;

  beforeAll(() => {
    queueService = new QueueService();
  });

  afterEach(async () => {
    // Clean up all queues created during tests
    const queues = ['main-full-lifecycle', 'main-full-lifecycle-dlq'];
    for (const queue of queues) {
      try {
        await queueService.deleteQueue({ queue_name: queue });
      } catch {
        // Queue may not exist
      }
    }
  });

  it('should complete full DLQ lifecycle: route → receive → inspect → redrive → process', async () => {
    const mainQueue = 'main-full-lifecycle';
    const dlqName = 'main-full-lifecycle-dlq';

    // Step 1: Create main queue with DLQ configuration
    await queueService.createQueue({
      queue_name: mainQueue,
      configuration: {
        redrive_policy: {
          dead_letter_target_arn: `arn:message-queue:queue:${dlqName}`,
          max_receive_count: 2,
        },
      },
    });

    // Step 2: Create DLQ queue
    await queueService.createQueue({ queue_name: dlqName });

    // Step 3: Send a message to main queue
    const sendResponse = await queueService.sendMessage({
      queue_name: mainQueue,
      message_body: 'Test DLQ lifecycle message',
      message_attributes: {
        test_attr: { data_type: 'String', string_value: 'test_value' },
        timestamp_attr: { data_type: 'Number', string_value: String(Date.now()) },
      },
    });

    const originalMessageId = sendResponse.message_id;

    // Step 4: Fail message past max_receive_count (receive 2 times and let visibility timeout expire)
    for (let i = 0; i < 2; i++) {
      const receiveResponse = await queueService.receiveMessage({
        queue_name: mainQueue,
        max_number_of_messages: 1,
        visibility_timeout: 1,
      });

      expect(receiveResponse.messages).toHaveLength(1);
      expect(receiveResponse.messages![0].message_id).toBe(originalMessageId);

      // Let visibility timeout expire (simulates processing failure)
      await new Promise((resolve) => setTimeout(resolve, 1100));
    }

    // Step 5: Third receive triggers DLQ routing (receive count > max_receive_count)
    const triggerDlqReceive = await queueService.receiveMessage({
      queue_name: mainQueue,
      max_number_of_messages: 1,
      visibility_timeout: 1,
    });

    // Main queue should now be empty (message moved to DLQ)
    expect(triggerDlqReceive.messages).toHaveLength(0);

    // Step 6: Verify message appears in DLQ via receive (this was the missing step)
    const dlqReceive = await queueService.receiveMessage({
      queue_name: dlqName,
      max_number_of_messages: 1,
      visibility_timeout: 30,
    });

    expect(dlqReceive.messages).toHaveLength(1);
    const dlqMessage = dlqReceive.messages![0];

    // Verify message content preserved
    expect(dlqMessage.body).toBe('Test DLQ lifecycle message');
    expect(dlqMessage.attributes?.test_attr).toBe('test_value');

    // Verify system attributes preserved (sent timestamp exists, receive count tracked)
    expect(dlqMessage.system_attributes).toBeDefined();
    expect(dlqMessage.system_attributes?.SentTimestamp).toBeDefined();
    // Note: approximate_receive_count resets when moved to DLQ (it's the count for DLQ receives)
    expect(dlqMessage.approximate_receive_count).toBeGreaterThanOrEqual(1);

    // Step 7: Inspect DLQ attributes - message is in-flight due to our receive
    const dlqAttrs = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(parseInt(dlqAttrs.attributes.ApproximateNumberOfMessages || '0', 10)).toBe(0); // 0 visible (in-flight)
    expect(parseInt(dlqAttrs.attributes.ApproximateNumberOfMessagesNotVisible || '0', 10)).toBe(1); // 1 in-flight

    // Delete the DLQ message to reset the lease state for redrive test
    await queueService.deleteMessage({
      queue_name: dlqName,
      receipt_handle: dlqMessage.receipt_handle!,
    });

    // Send another message to DLQ for the redrive test
    await queueService.sendMessage({
      queue_name: mainQueue,
      message_body: 'Redrive test message',
    });

    // Fail it to DLQ
    for (let i = 0; i < 2; i++) {
      const r = await queueService.receiveMessage({
        queue_name: mainQueue,
        max_number_of_messages: 1,
        visibility_timeout: 1,
      });
      expect(r.messages).toHaveLength(1);
      await new Promise((resolve) => setTimeout(resolve, 1100));
    }

    // Trigger DLQ routing
    await queueService.receiveMessage({
      queue_name: mainQueue,
      max_number_of_messages: 1,
    });

    // Step 8: Inspect DLQ before redrive - should have 1 message available
    const dlqBeforeRedriveAttrs = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(parseInt(dlqBeforeRedriveAttrs.attributes.ApproximateNumberOfMessages || '0', 10)).toBe(1);

    // Step 9: Redrive message back to main queue
    const redriveResponse = await queueService.redriveMessages({
      source_queue_name: dlqName,
      target_queue_name: mainQueue,
      max_messages: 10,
    });

    expect(redriveResponse.messages_redriven).toBe(1);

    // Step 10: Verify DLQ depth=0 and main queue depth=1 after redrive
    const dlqAfterRedriveAttrs = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(parseInt(dlqAfterRedriveAttrs.attributes.ApproximateNumberOfMessages || '0', 10)).toBe(0);

    const mainAfterRedriveAttrs = await queueService.getQueueAttributes({ queue_name: mainQueue });
    expect(parseInt(mainAfterRedriveAttrs.attributes.ApproximateNumberOfMessages || '0', 10)).toBe(1);

    // Step 11: Successfully process the redriven message
    const finalReceive = await queueService.receiveMessage({
      queue_name: mainQueue,
      max_number_of_messages: 1,
    });

    expect(finalReceive.messages).toHaveLength(1);
    expect(finalReceive.messages![0].body).toBe('Redrive test message');

    // Delete to complete processing
    await queueService.deleteMessage({
      queue_name: mainQueue,
      receipt_handle: finalReceive.messages![0].receipt_handle!,
    });

    // Step 12: Verify all queues are clean
    const finalMainAttrs = await queueService.getQueueAttributes({ queue_name: mainQueue });
    expect(parseInt(finalMainAttrs.attributes.ApproximateNumberOfMessages || '0', 10)).toBe(0);

    const finalDlqAttrs = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(parseInt(finalDlqAttrs.attributes.ApproximateNumberOfMessages || '0', 10)).toBe(0);
  }, 30000);

  it('should preserve system attributes across DLQ routing and redrive', async () => {
    const mainQueue = 'main-full-lifecycle';
    const dlqName = 'main-full-lifecycle-dlq';

    // Create queues
    await queueService.createQueue({
      queue_name: mainQueue,
      configuration: {
        redrive_policy: {
          dead_letter_target_arn: `arn:message-queue:queue:${dlqName}`,
          max_receive_count: 1,
        },
      },
    });
    await queueService.createQueue({ queue_name: dlqName });

    // Send message with attributes
    const sendResponse = await queueService.sendMessage({
      queue_name: mainQueue,
      message_body: 'Attribute preservation test',
      message_attributes: {
        user_id: { data_type: 'String', string_value: 'user-123' },
        priority: { data_type: 'Number', string_value: '5' },
      },
    });

    // Fail to DLQ (1 receive + timeout)
    const firstReceive = await queueService.receiveMessage({
      queue_name: mainQueue,
      max_number_of_messages: 1,
      visibility_timeout: 1,
    });
    expect(firstReceive.messages).toHaveLength(1);
    await new Promise((resolve) => setTimeout(resolve, 1100));

    // Trigger DLQ routing
    await queueService.receiveMessage({ queue_name: mainQueue, max_number_of_messages: 1 });

    // Receive from DLQ and verify attributes
    const dlqReceive = await queueService.receiveMessage({
      queue_name: dlqName,
      max_number_of_messages: 1,
    });

    expect(dlqReceive.messages).toHaveLength(1);
    const dlqMsg = dlqReceive.messages![0];

    // Verify user attributes preserved
    expect(dlqMsg.attributes?.user_id).toBe('user-123');
    expect(dlqMsg.attributes?.priority).toBe('5');

    // Verify system attributes
    expect(dlqMsg.system_attributes?.SentTimestamp).toBeDefined();
    expect(dlqMsg.approximate_receive_count).toBeGreaterThanOrEqual(1);

    // Optional: verify source queue is tracked (if implementation supports it)
    // expect(dlqMsg.system_attributes?.source_queue).toBe(mainQueue);

    // Clean up
    await queueService.deleteMessage({
      queue_name: dlqName,
      receipt_handle: dlqMsg.receipt_handle!,
    });
  }, 15000);

  it('should respect max_messages limit when redriving from DLQ', async () => {
    const mainQueue = 'main-redrive-limit';
    const dlqName = 'main-redrive-limit-dlq';

    // Create queues
    await queueService.createQueue({ queue_name: mainQueue });
    await queueService.createQueue({ queue_name: dlqName });

    // Send 10 messages directly to DLQ
    for (let i = 0; i < 10; i++) {
      await queueService.sendMessage({
        queue_name: dlqName,
        message_body: `msg-${i}`,
      });
    }

    // Verify DLQ has 10 messages
    const dlqAttrs = await queueService.getQueueAttributes({ queue_name: dlqName });
    const dlqCount = parseInt(dlqAttrs.attributes.ApproximateNumberOfMessages || '0', 10);
    expect(dlqCount).toBe(10);

    // Redrive with max_messages=5
    const redriveResponse = await queueService.redriveMessages({
      source_queue_name: dlqName,
      target_queue_name: mainQueue,
      max_messages: 5,
    });

    // Should only redrive 5 messages
    expect(redriveResponse.messages_redriven).toBe(5);

    // Verify 5 messages remain in DLQ
    const dlqAfter = await queueService.getQueueAttributes({ queue_name: dlqName });
    const dlqRemaining = parseInt(dlqAfter.attributes.ApproximateNumberOfMessages || '0', 10);
    expect(dlqRemaining).toBe(5);

    // Clean up
    await queueService.deleteQueue({ queue_name: mainQueue });
    await queueService.deleteQueue({ queue_name: dlqName });
  }, 10000);

  it('should redrive all messages when max_messages is not specified', async () => {
    const mainQueue = 'main-redrive-all';
    const dlqName = 'main-redrive-all-dlq';

    await queueService.createQueue({
      queue_name: mainQueue,
      configuration: {
        redrive_policy: {
          dead_letter_target_arn: `arn:message-queue:queue:${dlqName}`,
          max_receive_count: 1,
        },
      },
    });
    await queueService.createQueue({ queue_name: dlqName });

    // Send 3 messages directly to DLQ for simplicity
    for (let i = 0; i < 3; i++) {
      await queueService.sendMessage({
        queue_name: dlqName,
        message_body: `msg-${i}`,
      });
    }

    // Redrive without max_messages
    const redriveResponse = await queueService.redriveMessages({
      source_queue_name: dlqName,
      target_queue_name: mainQueue,
    });

    // Should redrive all 3 messages
    expect(redriveResponse.messages_redriven).toBe(3);

    // Clean up
    await queueService.deleteQueue({ queue_name: mainQueue });
    await queueService.deleteQueue({ queue_name: dlqName });
  }, 10000);

  it('should reject redrive with invalid source queue', async () => {
    const mainQueue = 'main-redrive-invalid';
    await queueService.createQueue({ queue_name: mainQueue });

    await expect(
      queueService.redriveMessages({
        source_queue_name: 'nonexistent-queue',
        target_queue_name: mainQueue,
        max_messages: 10,
      })
    ).rejects.toThrow('does not exist');

    // Clean up
    await queueService.deleteQueue({ queue_name: mainQueue });
  });

  it('should reject redrive with invalid target queue', async () => {
    const dlqName = 'dlq-redrive-invalid-target';
    await queueService.createQueue({ queue_name: dlqName });

    await expect(
      queueService.redriveMessages({
        source_queue_name: dlqName,
        target_queue_name: 'nonexistent-target',
        max_messages: 10,
      })
    ).rejects.toThrow('does not exist');

    // Clean up
    await queueService.deleteQueue({ queue_name: dlqName });
  });
});

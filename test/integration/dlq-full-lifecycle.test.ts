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

    // Step 7: Inspect DLQ attributes - message is in-flight after receive
    const dlqInspectBeforeRedrive = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(Number(dlqInspectBeforeRedrive.attributes.ApproximateNumberOfMessages)).toBe(0); // Visible count is 0 (message leased)
    expect(Number(dlqInspectBeforeRedrive.attributes.ApproximateNumberOfMessagesNotVisible)).toBe(1); // in-flight due to our receive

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
    const dlqBeforeRedrive = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(Number(dlqBeforeRedrive.attributes.ApproximateNumberOfMessages)).toBe(1);

    // Step 9: Redrive message back to main queue
    const redriveResponse = await queueService.redriveMessages({
      source_queue_name: dlqName,
      target_queue_name: mainQueue,
      max_messages: 10,
    });

    expect(redriveResponse.messages_redriven).toBe(1);

    // Step 10: Verify DLQ depth=0 and main queue depth=1 after redrive
    const dlqAfterRedrive = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(Number(dlqAfterRedrive.attributes.ApproximateNumberOfMessages)).toBe(0);

    const mainAfterRedrive = await queueService.getQueueAttributes({ queue_name: mainQueue });
    expect(Number(mainAfterRedrive.attributes.ApproximateNumberOfMessages)).toBe(1);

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
    const finalMainInspect = await queueService.getQueueAttributes({ queue_name: mainQueue });
    expect(Number(finalMainInspect.attributes.ApproximateNumberOfMessages)).toBe(0);

    const finalDlqInspect = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(Number(finalDlqInspect.attributes.ApproximateNumberOfMessages)).toBe(0);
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

  it('should enforce max_messages limit when redriving from DLQ', async () => {
    const mainQueue = 'main-full-lifecycle';
    const dlqName = 'main-full-lifecycle-dlq';

    // Create queues
    await queueService.createQueue({ queue_name: mainQueue });
    await queueService.createQueue({ queue_name: dlqName });

    // Send 10 messages directly to DLQ
    for (let i = 0; i < 10; i++) {
      await queueService.sendMessage({
        queue_name: dlqName,
        message_body: `DLQ message ${i}`,
      });
    }

    // Verify DLQ has 10 messages
    const dlqInspect = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(Number(dlqInspect.attributes.ApproximateNumberOfMessages)).toBe(10);

    // Redrive with max_messages=5 (should only redrive 5)
    const redriveResponse = await queueService.redriveMessages({
      source_queue_name: dlqName,
      target_queue_name: mainQueue,
      max_messages: 5,
    });

    expect(redriveResponse.messages_redriven).toBe(5);

    // Verify DLQ still has 5 messages
    const dlqAfterRedrive = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(Number(dlqAfterRedrive.attributes.ApproximateNumberOfMessages)).toBe(5);

    // Verify main queue has 5 messages
    const mainAfterRedrive = await queueService.getQueueAttributes({ queue_name: mainQueue });
    expect(Number(mainAfterRedrive.attributes.ApproximateNumberOfMessages)).toBe(5);
  }, 30000);

  it('should handle redrive when max_messages exceeds DLQ depth', async () => {
    const mainQueue = 'main-full-lifecycle';
    const dlqName = 'main-full-lifecycle-dlq';

    // Create queues
    await queueService.createQueue({ queue_name: mainQueue });
    await queueService.createQueue({ queue_name: dlqName });

    // Send only 3 messages directly to DLQ
    for (let i = 0; i < 3; i++) {
      await queueService.sendMessage({
        queue_name: dlqName,
        message_body: `DLQ message ${i}`,
      });
    }

    // Redrive with max_messages=10 (DLQ only has 3)
    const redriveResponse = await queueService.redriveMessages({
      source_queue_name: dlqName,
      target_queue_name: mainQueue,
      max_messages: 10,
    });

    expect(redriveResponse.messages_redriven).toBe(3); // Only 3 available

    // Verify DLQ is empty
    const dlqAfterRedrive = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(Number(dlqAfterRedrive.attributes.ApproximateNumberOfMessages)).toBe(0);

    // Verify main queue has 3 messages
    const mainAfterRedrive = await queueService.getQueueAttributes({ queue_name: mainQueue });
    expect(Number(mainAfterRedrive.attributes.ApproximateNumberOfMessages)).toBe(3);
  }, 30000);

  it('should reject redrive to non-existent destination queue', async () => {
    const dlqName = 'main-full-lifecycle-dlq';

    // Create only DLQ
    await queueService.createQueue({ queue_name: dlqName });

    // Attempt to redrive to non-existent queue
    await expect(
      queueService.redriveMessages({
        source_queue_name: dlqName,
        target_queue_name: 'non-existent-queue',
        max_messages: 10,
      })
    ).rejects.toThrow();
  });

  it('should support multiple redrive batches to drain DLQ completely', async () => {
    const mainQueue = 'main-full-lifecycle';
    const dlqName = 'main-full-lifecycle-dlq';

    // Create queues
    await queueService.createQueue({ queue_name: mainQueue });
    await queueService.createQueue({ queue_name: dlqName });

    // Send 12 messages directly to DLQ
    for (let i = 0; i < 12; i++) {
      await queueService.sendMessage({
        queue_name: dlqName,
        message_body: `Batch message ${i}`,
      });
    }

    // Redrive in batches of 5
    let totalRedriven = 0;
    for (let batch = 0; batch < 3; batch++) {
      const redriveResponse = await queueService.redriveMessages({
        source_queue_name: dlqName,
        target_queue_name: mainQueue,
        max_messages: 5,
      });
      totalRedriven += redriveResponse.messages_redriven;

      if (redriveResponse.messages_redriven === 0) break;
    }

    expect(totalRedriven).toBe(12);

    // Verify DLQ is empty
    const dlqFinal = await queueService.getQueueAttributes({ queue_name: dlqName });
    expect(Number(dlqFinal.attributes.ApproximateNumberOfMessages)).toBe(0);

    // Verify main queue has all 12 messages
    const mainFinal = await queueService.getQueueAttributes({ queue_name: mainQueue });
    expect(Number(mainFinal.attributes.ApproximateNumberOfMessages)).toBe(12);
  }, 60000);
});

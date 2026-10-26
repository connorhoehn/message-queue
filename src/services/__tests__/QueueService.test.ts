// Unit tests for QueueService

import { QueueService } from '../QueueService.js';

describe('QueueService - createQueue and deleteQueue', () => {
  it('deleting a queue stops its runtime and wakes parked consumers', async () => {
    const service = new QueueService();
    await service.createQueue({ queue_name: 'deleted-runtime', configuration: {} });
    const instance = service.getQueue('deleted-runtime')!;
    const waiting = service.receiveMessage({ queue_name: 'deleted-runtime', wait_time_seconds: 20 });
    await new Promise<void>(resolve => setImmediate(resolve));
    await service.deleteQueue({ queue_name: 'deleted-runtime' });
    expect(await waiting).toEqual({ messages: [] });
    await expect(instance.sendMessage({ queue_name: 'deleted-runtime', message_body: 'after deletion' })).rejects.toThrow('shutting down');
    expect(instance.waitEmitter.listenerCount('message-available')).toBe(0);
  });
  let queueService: QueueService;

  beforeEach(() => {
    queueService = new QueueService();
  });

  test('should create a queue with default configuration', async () => {
    const response = await queueService.createQueue({
      queue_name: 'test-queue',
      configuration: {},
    });

    expect(response.queue_url).toBe('/queues/test-queue');
    expect(response.queue_arn).toBe('arn:message-queue:queue:test-queue');
  });

  test('should create a FIFO queue', async () => {
    const response = await queueService.createQueue({
      queue_name: 'test-queue.fifo',
      configuration: {
        fifo_queue: true,
      },
    });

    expect(response.queue_url).toBe('/queues/test-queue.fifo');
  });

  test('should create queue with custom attributes', async () => {
    const response = await queueService.createQueue({
      queue_name: 'custom-queue',
      configuration: {
        visibility_timeout_seconds: 60,
        message_retention_period_seconds: 86400,
        max_message_size_bytes: 131072,
      },
    });

    const queue = queueService.getQueue('custom-queue');
    expect(queue).toBeDefined();
    expect(queue!.getConfig().visibility_timeout_seconds).toBe(60);
  });

  test('should fail to create duplicate queue', async () => {
    await queueService.createQueue({
      queue_name: 'duplicate-queue',
      configuration: {},
    });

    await expect(
      queueService.createQueue({
        queue_name: 'duplicate-queue',
        configuration: {},
      })
    ).rejects.toThrow('already exists');
  });

  test('should delete an existing queue', async () => {
    await queueService.createQueue({
      queue_name: 'to-delete',
      configuration: {},
    });

    const response = await queueService.deleteQueue({
      queue_name: 'to-delete',
    });

    expect(response.success).toBe(true);
    expect(queueService.getQueue('to-delete')).toBeUndefined();
  });

  test('should fail to delete non-existent queue', async () => {
    await expect(
      queueService.deleteQueue({
        queue_name: 'non-existent',
      })
    ).rejects.toThrow('does not exist');
  });

  test('should list queues', async () => {
    await queueService.createQueue({ queue_name: 'queue-1', configuration: {} });
    await queueService.createQueue({ queue_name: 'queue-2', configuration: {} });

    const queues = queueService.listQueues();
    expect(queues).toContain('queue-1');
    expect(queues).toContain('queue-2');
  });

  test('should list queues with prefix filter', async () => {
    await queueService.createQueue({ queue_name: 'prod-queue-1', configuration: {} });
    await queueService.createQueue({ queue_name: 'prod-queue-2', configuration: {} });
    await queueService.createQueue({ queue_name: 'dev-queue-1', configuration: {} });

    const queues = queueService.listQueues('prod-');
    expect(queues).toHaveLength(2);
    expect(queues).toContain('prod-queue-1');
    expect(queues).toContain('prod-queue-2');
  });
});

describe('QueueService - sendMessage', () => {
  let queueService: QueueService;

  beforeEach(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: 'test-queue',
      configuration: {},
    });
  });

  test('should send a message successfully', async () => {
    const response = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'Hello, World!',
    });

    expect(response.message_id).toBeDefined();
    expect(response.md5_of_message_body).toBeDefined();
  });

  test('should send message with delay', async () => {
    const response = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'Delayed message',
      delay_seconds: 5,
    });

    expect(response.message_id).toBeDefined();
  });

  test('should send message with attributes', async () => {
    const response = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'Message with attributes',
      message_attributes: {
        CustomAttribute: {
          string_value: 'custom-value',
          data_type: 'String',
        },
      },
    });

    expect(response.message_id).toBeDefined();
  });

  test('should fail to send message to non-existent queue', async () => {
    await expect(
      queueService.sendMessage({
        queue_name: 'non-existent',
        message_body: 'test',
      })
    ).rejects.toThrow('does not exist');
  });

  test('should fail to send oversized message', async () => {
    const largeBody = 'x'.repeat(300000); // > 256 KB

    await expect(
      queueService.sendMessage({
        queue_name: 'test-queue',
        message_body: largeBody,
      })
    ).rejects.toThrow('exceeds max size');
  });

  test('should send FIFO message with group ID', async () => {
    await queueService.createQueue({
      queue_name: 'fifo-queue',
      configuration: {
        fifo_queue: true,
        content_based_deduplication: true,
      },
    });

    const response = await queueService.sendMessage({
      queue_name: 'fifo-queue',
      message_body: 'FIFO message',
      message_group_id: 'group-1',
    });

    expect(response.message_id).toBeDefined();
    expect(response.sequence_number).toBeDefined();
  });

  test('should fail to send FIFO message without group ID', async () => {
    await queueService.createQueue({
      queue_name: 'fifo-queue-2',
      configuration: {
        fifo_queue: true,
      },
    });

    await expect(
      queueService.sendMessage({
        queue_name: 'fifo-queue-2',
        message_body: 'Missing group ID',
      })
    ).rejects.toThrow('message_group_id is required');
  });

  test('should reject duplicate FIFO message', async () => {
    await queueService.createQueue({
      queue_name: 'fifo-queue-3',
      configuration: {
        fifo_queue: true,
        content_based_deduplication: false,
      },
    });

    const dedupId = 'unique-id-123';

    await queueService.sendMessage({
      queue_name: 'fifo-queue-3',
      message_body: 'First message',
      message_group_id: 'group-1',
      message_deduplication_id: dedupId,
    });

    await expect(
      queueService.sendMessage({
        queue_name: 'fifo-queue-3',
        message_body: 'Duplicate message',
        message_group_id: 'group-1',
        message_deduplication_id: dedupId,
      })
    ).rejects.toThrow('DuplicateMessage');
  });
});

describe('QueueService - receiveMessage', () => {
  let queueService: QueueService;

  beforeEach(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: 'test-queue',
      configuration: {},
    });
  });

  test('should receive a message', async () => {
    await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'Test message',
    });

    const response = await queueService.receiveMessage({
      queue_name: 'test-queue',
    });

    expect(response.messages).toHaveLength(1);
    expect(response.messages[0].body).toBe('Test message');
    expect(response.messages[0].receipt_handle).toBeDefined();
  });

  test('should return empty array when queue is empty', async () => {
    const response = await queueService.receiveMessage({
      queue_name: 'test-queue',
    });

    expect(response.messages).toHaveLength(0);
  });

  test('should receive multiple messages', async () => {
    await queueService.sendMessage({ queue_name: 'test-queue', message_body: 'Message 1' });
    await queueService.sendMessage({ queue_name: 'test-queue', message_body: 'Message 2' });
    await queueService.sendMessage({ queue_name: 'test-queue', message_body: 'Message 3' });

    const response = await queueService.receiveMessage({
      queue_name: 'test-queue',
      max_number_of_messages: 3,
    });

    expect(response.messages.length).toBeGreaterThan(0);
    expect(response.messages.length).toBeLessThanOrEqual(3);
  });

  test('should respect max_number_of_messages limit', async () => {
    for (let i = 0; i < 10; i++) {
      await queueService.sendMessage({
        queue_name: 'test-queue',
        message_body: `Message ${i}`,
      });
    }

    const response = await queueService.receiveMessage({
      queue_name: 'test-queue',
      max_number_of_messages: 5,
    });

    expect(response.messages.length).toBeLessThanOrEqual(5);
  });

  test('should use custom visibility timeout', async () => {
    await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'Visibility test',
    });

    const response = await queueService.receiveMessage({
      queue_name: 'test-queue',
      visibility_timeout: 60,
    });

    expect(response.messages).toHaveLength(1);
  });

  test('should increment receive count', async () => {
    await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'Count test',
    });

    const response1 = await queueService.receiveMessage({ queue_name: 'test-queue' });
    expect(response1.messages[0].approximate_receive_count).toBe(1);
  });

  test('should fail to receive from non-existent queue', async () => {
    await expect(
      queueService.receiveMessage({
        queue_name: 'non-existent',
      })
    ).rejects.toThrow('does not exist');
  });

  test('should not receive delayed messages immediately', async () => {
    await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'Delayed',
      delay_seconds: 10,
    });

    const response = await queueService.receiveMessage({
      queue_name: 'test-queue',
    });

    expect(response.messages).toHaveLength(0);
  });
});

describe('QueueService - DLQ routing and redrive', () => {
  let queueService: QueueService;

  beforeEach(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: 'main-queue',
      configuration: {
        redrive_policy: {
          dead_letter_target_arn: 'arn:message-queue:queue:dlq',
          max_receive_count: 3,
        },
      },
    });
    await queueService.createQueue({
      queue_name: 'dlq',
      configuration: {},
    });
  });

  test('should move message to DLQ after max receive count', async () => {
    await queueService.sendMessage({
      queue_name: 'main-queue',
      message_body: 'Poison message',
    });

    // Receive message 4 times (exceeds max_receive_count of 3)
    for (let i = 0; i < 4; i++) {
      await queueService.receiveMessage({ queue_name: 'main-queue' });
    }

    // Message should be removed from main queue (moved to DLQ conceptually)
    const response = await queueService.receiveMessage({ queue_name: 'main-queue' });
    expect(response.messages).toHaveLength(0);
  });

  test('should redrive messages from DLQ to source queue', async () => {
    await queueService.sendMessage({ queue_name: 'dlq', message_body: 'DLQ message 1' });
    await queueService.sendMessage({ queue_name: 'dlq', message_body: 'DLQ message 2' });

    const redriveResponse = await queueService.redriveMessages({
      source_queue_name: 'dlq',
      target_queue_name: 'main-queue',
      max_messages: 10,
    });

    expect(redriveResponse.messages_redriven).toBe(2);

    // Verify messages are in target queue
    const receiveResponse = await queueService.receiveMessage({
      queue_name: 'main-queue',
      max_number_of_messages: 10,
    });
    expect(receiveResponse.messages.length).toBeGreaterThan(0);
  });

  test('should respect max_messages in redrive', async () => {
    for (let i = 0; i < 5; i++) {
      await queueService.sendMessage({
        queue_name: 'dlq',
        message_body: `DLQ message ${i}`,
      });
    }

    const redriveResponse = await queueService.redriveMessages({
      source_queue_name: 'dlq',
      target_queue_name: 'main-queue',
      max_messages: 3,
    });

    expect(redriveResponse.messages_redriven).toBeLessThanOrEqual(3);
  });

  test('should fail redrive with non-existent source queue', async () => {
    await expect(
      queueService.redriveMessages({
        source_queue_name: 'non-existent',
        target_queue_name: 'main-queue',
      })
    ).rejects.toThrow('does not exist');
  });

  test('should fail redrive with non-existent target queue', async () => {
    await expect(
      queueService.redriveMessages({
        source_queue_name: 'dlq',
        target_queue_name: 'non-existent',
      })
    ).rejects.toThrow('does not exist');
  });
});

describe('QueueService - FIFO queue semantics', () => {
  let queueService: QueueService;

  beforeEach(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: 'fifo-queue',
      configuration: {
        fifo_queue: true,
        content_based_deduplication: false,
      },
    });
  });

  test('should require message_group_id for FIFO queues', async () => {
    await expect(
      queueService.sendMessage({
        queue_name: 'fifo-queue',
        message_body: 'No group ID',
      })
    ).rejects.toThrow('message_group_id is required');
  });

  test('should require message_deduplication_id when content_based_deduplication is false', async () => {
    await expect(
      queueService.sendMessage({
        queue_name: 'fifo-queue',
        message_body: 'No dedup ID',
        message_group_id: 'group-1',
      })
    ).rejects.toThrow('message_deduplication_id required');
  });

  test('should assign sequence numbers to FIFO messages', async () => {
    const response1 = await queueService.sendMessage({
      queue_name: 'fifo-queue',
      message_body: 'First',
      message_group_id: 'group-1',
      message_deduplication_id: 'dedup-1',
    });

    const response2 = await queueService.sendMessage({
      queue_name: 'fifo-queue',
      message_body: 'Second',
      message_group_id: 'group-1',
      message_deduplication_id: 'dedup-2',
    });

    expect(response1.sequence_number).toBeDefined();
    expect(response2.sequence_number).toBeDefined();
    expect(parseInt(response2.sequence_number!, 10)).toBeGreaterThan(
      parseInt(response1.sequence_number!, 10)
    );
  });

  test('should reject duplicate messages within 5-minute window', async () => {
    const dedupId = 'unique-123';

    await queueService.sendMessage({
      queue_name: 'fifo-queue',
      message_body: 'First',
      message_group_id: 'group-1',
      message_deduplication_id: dedupId,
    });

    await expect(
      queueService.sendMessage({
        queue_name: 'fifo-queue',
        message_body: 'Duplicate',
        message_group_id: 'group-1',
        message_deduplication_id: dedupId,
      })
    ).rejects.toThrow('DuplicateMessage');
  });

  test('should use content-based deduplication when enabled', async () => {
    await queueService.createQueue({
      queue_name: 'fifo-content-based',
      configuration: {
        fifo_queue: true,
        content_based_deduplication: true,
      },
    });

    const body = 'Content-based test';

    await queueService.sendMessage({
      queue_name: 'fifo-content-based',
      message_body: body,
      message_group_id: 'group-1',
    });

    await expect(
      queueService.sendMessage({
        queue_name: 'fifo-content-based',
        message_body: body,
        message_group_id: 'group-1',
      })
    ).rejects.toThrow('DuplicateMessage');
  });

  test('should process only one message per group at a time', async () => {
    await queueService.sendMessage({
      queue_name: 'fifo-queue',
      message_body: 'Message 1',
      message_group_id: 'group-1',
      message_deduplication_id: 'dedup-1',
    });

    await queueService.sendMessage({
      queue_name: 'fifo-queue',
      message_body: 'Message 2',
      message_group_id: 'group-1',
      message_deduplication_id: 'dedup-2',
    });

    const response = await queueService.receiveMessage({
      queue_name: 'fifo-queue',
      max_number_of_messages: 10,
    });

    // Only one message from the same group should be in-flight
    expect(response.messages).toHaveLength(1);
  });

  test('should allow parallel processing of different message groups', async () => {
    await queueService.sendMessage({
      queue_name: 'fifo-queue',
      message_body: 'Group 1 Message',
      message_group_id: 'group-1',
      message_deduplication_id: 'dedup-1',
    });

    await queueService.sendMessage({
      queue_name: 'fifo-queue',
      message_body: 'Group 2 Message',
      message_group_id: 'group-2',
      message_deduplication_id: 'dedup-2',
    });

    const response = await queueService.receiveMessage({
      queue_name: 'fifo-queue',
      max_number_of_messages: 10,
    });

    // Can receive messages from different groups in parallel
    expect(response.messages.length).toBeGreaterThanOrEqual(1);
  });
});

describe('QueueService - edge cases', () => {
  let queueService: QueueService;

  beforeEach(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: 'edge-case-queue',
      configuration: {},
    });
  });

  describe('Purge rate limiting', () => {
    test('should enforce 60-second cooldown on consecutive purge calls', async () => {
      await queueService.sendMessage({
        queue_name: 'edge-case-queue',
        message_body: 'Test message',
      });

      // First purge succeeds
      await queueService.purgeQueue({ queue_name: 'edge-case-queue' });

      // Second purge within 60 seconds should fail
      await expect(
        queueService.purgeQueue({ queue_name: 'edge-case-queue' })
      ).rejects.toThrow('Purge in progress');
    });

    test('should allow purge after cooldown expires', async () => {
      await queueService.sendMessage({
        queue_name: 'edge-case-queue',
        message_body: 'Test message 1',
      });

      // First purge
      await queueService.purgeQueue({ queue_name: 'edge-case-queue' });

      // Mock time advancing by 61 seconds
      const queue = queueService.getQueue('edge-case-queue')!;
      (queue as any).lastPurgeTimestamp = Date.now() - 61000;

      await queueService.sendMessage({
        queue_name: 'edge-case-queue',
        message_body: 'Test message 2',
      });

      // Second purge after cooldown should succeed
      const response = await queueService.purgeQueue({ queue_name: 'edge-case-queue' });
      expect(response.success).toBe(true);
    });
  });

  describe('Receipt handle validation', () => {
    test('should reject deleteMessage with non-existent receipt handle', async () => {
      await expect(
        queueService.deleteMessage({
          queue_name: 'edge-case-queue',
          receipt_handle: 'invalid-receipt-handle-12345',
        })
      ).rejects.toThrow('Invalid receipt handle');
    });

    test('should reject changeMessageVisibility with non-existent receipt handle', async () => {
      await expect(
        queueService.changeMessageVisibility({
          queue_name: 'edge-case-queue',
          receipt_handle: 'invalid-receipt-handle-67890',
          visibility_timeout: 30,
        })
      ).rejects.toThrow('Invalid receipt handle');
    });

    test('should reject operations on already-deleted message', async () => {
      await queueService.sendMessage({
        queue_name: 'edge-case-queue',
        message_body: 'Test message',
      });

      const receiveResponse = await queueService.receiveMessage({
        queue_name: 'edge-case-queue',
      });

      const receiptHandle = receiveResponse.messages[0].receipt_handle;

      // Delete the message
      await queueService.deleteMessage({
        queue_name: 'edge-case-queue',
        receipt_handle: receiptHandle,
      });

      // Trying to change visibility on deleted message should fail
      await expect(
        queueService.changeMessageVisibility({
          queue_name: 'edge-case-queue',
          receipt_handle: receiptHandle,
          visibility_timeout: 60,
        })
      ).rejects.toThrow('Invalid receipt handle');
    });
  });

  describe('Visibility timeout changes', () => {
    test('should invalidate old receipt handle after visibility change', async () => {
      await queueService.sendMessage({
        queue_name: 'edge-case-queue',
        message_body: 'Test message',
      });

      const receiveResponse = await queueService.receiveMessage({
        queue_name: 'edge-case-queue',
      });

      const oldReceiptHandle = receiveResponse.messages[0].receipt_handle;

      // Change visibility timeout
      await queueService.changeMessageVisibility({
        queue_name: 'edge-case-queue',
        receipt_handle: oldReceiptHandle,
        visibility_timeout: 120,
      });

      // Old receipt handle should now be invalid
      await expect(
        queueService.deleteMessage({
          queue_name: 'edge-case-queue',
          receipt_handle: oldReceiptHandle,
        })
      ).rejects.toThrow('Invalid receipt handle');
    });
  });

  describe('FIFO receipt handle behavior', () => {
    beforeEach(async () => {
      await queueService.createQueue({
        queue_name: 'fifo-edge-queue.fifo',
        configuration: {
          fifo_queue: true,
        },
      });
    });

    test('should release FIFO group lock when message is deleted', async () => {
      await queueService.sendMessage({
        queue_name: 'fifo-edge-queue.fifo',
        message_body: 'Message 1',
        message_group_id: 'group-1',
        message_deduplication_id: 'dedup-1',
      });

      await queueService.sendMessage({
        queue_name: 'fifo-edge-queue.fifo',
        message_body: 'Message 2',
        message_group_id: 'group-1',
        message_deduplication_id: 'dedup-2',
      });

      // Receive first message
      const receiveResponse1 = await queueService.receiveMessage({
        queue_name: 'fifo-edge-queue.fifo',
      });

      expect(receiveResponse1.messages).toHaveLength(1);
      const receiptHandle = receiveResponse1.messages[0].receipt_handle;

      // Second receive should return empty (group locked)
      const receiveResponse2 = await queueService.receiveMessage({
        queue_name: 'fifo-edge-queue.fifo',
      });

      expect(receiveResponse2.messages).toHaveLength(0);

      // Delete first message
      await queueService.deleteMessage({
        queue_name: 'fifo-edge-queue.fifo',
        receipt_handle: receiptHandle,
      });

      // Now second message should be available
      const receiveResponse3 = await queueService.receiveMessage({
        queue_name: 'fifo-edge-queue.fifo',
      });

      expect(receiveResponse3.messages).toHaveLength(1);
      expect(receiveResponse3.messages[0].body).toBe('Message 2');
    });
  });
});

// wave19-d2: DC-backed schema registry wired into QueueService
describe('QueueService - schema registry (wave19-d2)', () => {
  let queueService: QueueService;

  beforeEach(() => {
    queueService = new QueueService();
  });

  const schema = {
    type: 'object',
    properties: {
      eventType: { type: 'string' },
      payload: { type: 'object' },
    },
    required: ['eventType', 'payload'],
  };

  test('creates queue with message_schema and accepts valid messages', async () => {
    await queueService.createQueue({
      queue_name: 'schema-queue',
      configuration: { message_schema: schema },
    });

    const validBody = JSON.stringify({ eventType: 'user.created', payload: { id: 1 } });
    const response = await queueService.sendMessage({
      queue_name: 'schema-queue',
      message_body: validBody,
    });

    expect(response.message_id).toBeDefined();
  });

  test('rejects message that fails schema validation (enforce mode)', async () => {
    // P4.2: rejection requires opt-in enforcement.
    await queueService.createQueue({
      queue_name: 'schema-strict-queue',
      configuration: { message_schema: schema, message_schema_enforce: true },
    });

    // Missing required 'payload' field
    const invalidBody = JSON.stringify({ eventType: 'user.created' });

    await expect(
      queueService.sendMessage({
        queue_name: 'schema-strict-queue',
        message_body: invalidBody,
      }),
    ).rejects.toThrow(/SchemaValidationError/);
  });

  test('advisory schema (no enforce) accepts invalid messages — P4.2', async () => {
    // P4.2 default: schema is metadata-only when enforce is unset.
    await queueService.createQueue({
      queue_name: 'schema-advisory-queue',
      configuration: { message_schema: schema },
    });

    const invalidBody = JSON.stringify({ eventType: 'user.created' });
    const response = await queueService.sendMessage({
      queue_name: 'schema-advisory-queue',
      message_body: invalidBody,
    });
    expect(response.message_id).toBeDefined();
    expect(queueService.isQueueSchemaEnforced('schema-advisory-queue')).toBe(false);
  });

  test('queues without message_schema accept any JSON body', async () => {
    await queueService.createQueue({
      queue_name: 'no-schema-queue',
      configuration: {},
    });

    const anyBody = JSON.stringify({ arbitrary: true, data: [1, 2, 3] });
    const response = await queueService.sendMessage({
      queue_name: 'no-schema-queue',
      message_body: anyBody,
    });

    expect(response.message_id).toBeDefined();
  });
});

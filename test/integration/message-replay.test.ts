// Integration test: message replay from offset and timestamp

import { QueueService } from '../../src/services/QueueService.js';

describe('Message replay integration', () => {
  let queueService: QueueService;

  beforeAll(() => {
    queueService = new QueueService();
  });

  afterEach(async () => {
    // Clean up all queues created during tests
    const queues = ['replay-source', 'replay-target'];
    for (const queue of queues) {
      try {
        await queueService.deleteQueue({ queue_name: queue });
      } catch {
        // Queue may not exist
      }
    }
  });

  it('should replay messages from a specific offset to the same queue', async () => {
    const queueName = 'replay-source';

    // Create queue
    await queueService.createQueue({ queue_name: queueName });

    // Send 5 messages
    for (let i = 0; i < 5; i++) {
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: `msg-${i}`,
      });
    }

    // Consume all messages
    for (let i = 0; i < 5; i++) {
      const receive = await queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 1,
      });
      expect(receive.messages).toHaveLength(1);
      await queueService.deleteMessage({
        queue_name: queueName,
        receipt_handle: receive.messages![0].receipt_handle!,
      });
    }

    // Queue should be empty
    const emptyReceive = await queueService.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
    });
    expect(emptyReceive.messages).toHaveLength(0);

    // Replay from offset 2 (should re-enqueue msg-2, msg-3, msg-4)
    const replayResponse = await queueService.replayMessages({
      queue_name: queueName,
      from_offset: 2,
    });

    expect(replayResponse.messages_replayed).toBe(3);

    // Verify replayed messages are available
    const replayedReceive = await queueService.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 3,
    });

    expect(replayedReceive.messages).toHaveLength(3);
    expect(replayedReceive.messages![0].body).toBe('msg-2');
    expect(replayedReceive.messages![1].body).toBe('msg-3');
    expect(replayedReceive.messages![2].body).toBe('msg-4');
  });

  it('should replay messages from a specific timestamp to the same queue', async () => {
    const queueName = 'replay-source';

    // Create queue
    await queueService.createQueue({ queue_name: queueName });

    // Send 3 messages with delay
    await queueService.sendMessage({
      queue_name: queueName,
      message_body: 'msg-before',
    });

    await new Promise((resolve) => setTimeout(resolve, 100));
    const timestampBoundary = new Date().toISOString();
    await new Promise((resolve) => setTimeout(resolve, 100));

    await queueService.sendMessage({
      queue_name: queueName,
      message_body: 'msg-after-1',
    });

    await queueService.sendMessage({
      queue_name: queueName,
      message_body: 'msg-after-2',
    });

    // Consume all
    for (let i = 0; i < 3; i++) {
      const r = await queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 1,
      });
      await queueService.deleteMessage({
        queue_name: queueName,
        receipt_handle: r.messages![0].receipt_handle!,
      });
    }

    // Replay from timestamp (should get msg-after-1 and msg-after-2)
    const replayResponse = await queueService.replayMessages({
      queue_name: queueName,
      from_timestamp: timestampBoundary,
    });

    expect(replayResponse.messages_replayed).toBe(2);

    // Verify replayed messages
    const replayed = await queueService.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 2,
    });

    expect(replayed.messages).toHaveLength(2);
    expect(replayed.messages![0].body).toBe('msg-after-1');
    expect(replayed.messages![1].body).toBe('msg-after-2');
  });

  it('should replay messages to a different target queue', async () => {
    const sourceQueue = 'replay-source';
    const targetQueue = 'replay-target';

    // Create both queues
    await queueService.createQueue({ queue_name: sourceQueue });
    await queueService.createQueue({ queue_name: targetQueue });

    // Send 3 messages to source
    for (let i = 0; i < 3; i++) {
      await queueService.sendMessage({
        queue_name: sourceQueue,
        message_body: `msg-${i}`,
      });
    }

    // Replay all messages to target queue
    const replayResponse = await queueService.replayMessages({
      queue_name: sourceQueue,
      from_offset: 0,
      target_queue_name: targetQueue,
    });

    expect(replayResponse.messages_replayed).toBe(3);

    // Verify messages are in target queue
    const targetReceive = await queueService.receiveMessage({
      queue_name: targetQueue,
      max_number_of_messages: 3,
    });

    expect(targetReceive.messages).toHaveLength(3);
    expect(targetReceive.messages![0].body).toBe('msg-0');
    expect(targetReceive.messages![1].body).toBe('msg-1');
    expect(targetReceive.messages![2].body).toBe('msg-2');

    // Verify source queue still has original messages
    const sourceReceive = await queueService.receiveMessage({
      queue_name: sourceQueue,
      max_number_of_messages: 3,
    });

    expect(sourceReceive.messages).toHaveLength(3);
  });

  it('should reject replay without offset or timestamp', async () => {
    const queueName = 'replay-source';
    await queueService.createQueue({ queue_name: queueName });

    await expect(
      queueService.replayMessages({
        queue_name: queueName,
      })
    ).rejects.toThrow('Either from_offset or from_timestamp must be specified');
  });

  it('should reject replay for nonexistent queue', async () => {
    await expect(
      queueService.replayMessages({
        queue_name: 'nonexistent',
        from_offset: 0,
      })
    ).rejects.toThrow('does not exist');
  });

  it('should reject replay with nonexistent target queue', async () => {
    const sourceQueue = 'replay-source';
    await queueService.createQueue({ queue_name: sourceQueue });

    await expect(
      queueService.replayMessages({
        queue_name: sourceQueue,
        from_offset: 0,
        target_queue_name: 'nonexistent',
      })
    ).rejects.toThrow('does not exist');
  });

  it('should handle replay from offset beyond log size', async () => {
    const queueName = 'replay-source';
    await queueService.createQueue({ queue_name: queueName });

    // Send 2 messages
    await queueService.sendMessage({ queue_name: queueName, message_body: 'msg-0' });
    await queueService.sendMessage({ queue_name: queueName, message_body: 'msg-1' });

    // Replay from offset 100 (beyond log size)
    const replayResponse = await queueService.replayMessages({
      queue_name: queueName,
      from_offset: 100,
    });

    // Should replay 0 messages
    expect(replayResponse.messages_replayed).toBe(0);
  });

  it('should preserve message attributes during replay', async () => {
    const queueName = 'replay-source';
    await queueService.createQueue({ queue_name: queueName });

    // Send message with attributes
    await queueService.sendMessage({
      queue_name: queueName,
      message_body: 'test',
      message_attributes: {
        user_id: { data_type: 'String', string_value: 'user-123' },
        priority: { data_type: 'Number', string_value: '5' },
      },
    });

    // Consume original
    const originalReceive = await queueService.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
    });
    await queueService.deleteMessage({
      queue_name: queueName,
      receipt_handle: originalReceive.messages![0].receipt_handle!,
    });

    // Replay
    await queueService.replayMessages({
      queue_name: queueName,
      from_offset: 0,
    });

    // Verify attributes preserved
    const replayedReceive = await queueService.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
    });

    expect(replayedReceive.messages).toHaveLength(1);
    expect(replayedReceive.messages![0].attributes?.user_id).toBe('user-123');
    expect(replayedReceive.messages![0].attributes?.priority).toBe('5');
  });
});

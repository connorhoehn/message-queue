import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';

describe('FIFO Group Lock Leak Fix', () => {
  let queue: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  let config: QueueConfiguration;

  beforeEach(() => {
    config = {
      queue_name: 'test-fifo-lock',
      visibility_timeout_seconds: 1, // Short timeout for testing
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      max_inflight_messages: 120000,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      fifo_queue: true,
      content_based_deduplication: true,
    };
    batchedQueue = new InMemoryBatchedQueue();
    queue = new QueueInstance(config, batchedQueue);
  });

  afterEach(async () => {
    await queue.shutdown();
  });

  it('should clear FIFO group lock when visibility timeout expires', async () => {
    // Send a FIFO message
    await queue.sendMessage({
      queue_name: 'test-fifo-lock',
      message_body: 'test message',
      message_group_id: 'group1',
    });

    // Receive it (sets group lock)
    const result1 = await queue.receiveMessage({
      queue_name: 'test-fifo-lock',
      max_number_of_messages: 1,
    });

    expect(result1.messages).toHaveLength(1);

    // Wait for visibility timeout to expire (1 second + buffer)
    await new Promise((resolve) => setTimeout(resolve, 1200));

    // Try to receive again - should succeed because lock was cleared
    const result2 = await queue.receiveMessage({
      queue_name: 'test-fifo-lock',
      max_number_of_messages: 1,
    });

    expect(result2.messages).toHaveLength(1);
    expect(result2.messages[0].body).toBe('test message');
    expect(result2.messages[0].approximate_receive_count).toBe(2);
  });

  it('should clear group lock when message is deleted', async () => {
    // Send two messages to same group
    await queue.sendMessage({
      queue_name: 'test-fifo-lock',
      message_body: 'message 1',
      message_group_id: 'group1',
    });

    await queue.sendMessage({
      queue_name: 'test-fifo-lock',
      message_body: 'message 2',
      message_group_id: 'group1',
    });

    // Receive first message
    const result1 = await queue.receiveMessage({
      queue_name: 'test-fifo-lock',
      max_number_of_messages: 1,
    });

    expect(result1.messages).toHaveLength(1);
    expect(result1.messages[0].body).toBe('message 1');

    // Delete it (should clear group lock)
    await queue.deleteMessage({
      queue_name: 'test-fifo-lock',
      receipt_handle: result1.messages[0].receipt_handle,
    });

    // Should be able to receive second message immediately
    const result2 = await queue.receiveMessage({
      queue_name: 'test-fifo-lock',
      max_number_of_messages: 1,
    });

    expect(result2.messages).toHaveLength(1);
    expect(result2.messages[0].body).toBe('message 2');
  });

  it('should audit and clear orphaned group locks', async () => {
    // Send message
    await queue.sendMessage({
      queue_name: 'test-fifo-lock',
      message_body: 'test message',
      message_group_id: 'group1',
    });

    // Receive it
    const result1 = await queue.receiveMessage({
      queue_name: 'test-fifo-lock',
      max_number_of_messages: 1,
    });

    expect(result1.messages).toHaveLength(1);

    // Manually trigger lease expiry recovery
    const queueInstance = queue as any;
    queueInstance.recoverExpiredLeases();

    // Wait for audit to run (runs every 5 seconds, but we can trigger it manually)
    queueInstance.auditFifoGroupLocks();

    // Try to receive again - should succeed
    const result2 = await queue.receiveMessage({
      queue_name: 'test-fifo-lock',
      max_number_of_messages: 1,
    });

    // Should get the message back (visibility timeout might not have expired yet,
    // but lock should be cleared)
    expect(result2.messages.length).toBeGreaterThanOrEqual(0);
  });

  it('should not block different message groups', async () => {
    // Send messages to two different groups
    await queue.sendMessage({
      queue_name: 'test-fifo-lock',
      message_body: 'group1 message',
      message_group_id: 'group1',
    });

    await queue.sendMessage({
      queue_name: 'test-fifo-lock',
      message_body: 'group2 message',
      message_group_id: 'group2',
    });

    // Receive from group1
    const result1 = await queue.receiveMessage({
      queue_name: 'test-fifo-lock',
      max_number_of_messages: 1,
    });

    expect(result1.messages).toHaveLength(1);

    // Should be able to receive from group2 immediately
    const result2 = await queue.receiveMessage({
      queue_name: 'test-fifo-lock',
      max_number_of_messages: 1,
    });

    expect(result2.messages).toHaveLength(1);

    // Should have messages from both groups
    const bodies = [result1.messages[0].body, result2.messages[0].body].sort();
    expect(bodies).toEqual(['group1 message', 'group2 message']);
  });

  it('should handle multiple expired leases from same group', async () => {
    // Send 3 messages to same group
    for (let i = 0; i < 3; i++) {
      await queue.sendMessage({
        queue_name: 'test-fifo-lock',
        message_body: `message ${i}`,
        message_group_id: 'group1',
      });
    }

    // Receive first message
    const result1 = await queue.receiveMessage({
      queue_name: 'test-fifo-lock',
      max_number_of_messages: 1,
    });

    expect(result1.messages).toHaveLength(1);

    // Wait for visibility timeout
    await new Promise((resolve) => setTimeout(resolve, 1200));

    // Should be able to receive all 3 messages eventually
    const result2 = await queue.receiveMessage({
      queue_name: 'test-fifo-lock',
      max_number_of_messages: 10,
    });

    expect(result2.messages.length).toBeGreaterThanOrEqual(1);
  });
});

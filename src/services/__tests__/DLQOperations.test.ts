import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';

describe('DLQ Operations', () => {
  let mainQueue: QueueInstance;
  let dlqQueue: QueueInstance;
  let mainBatchedQueue: InMemoryBatchedQueue<any>;
  let dlqBatchedQueue: InMemoryBatchedQueue<any>;

  beforeEach(() => {
    const dlqConfig: QueueConfiguration = {
      queue_name: 'test-dlq',
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      max_inflight_messages: 120000,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      fifo_queue: false,
      content_based_deduplication: false,
    };

    const mainConfig: QueueConfiguration = {
      queue_name: 'test-main',
      visibility_timeout_seconds: 1,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      max_inflight_messages: 120000,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      fifo_queue: false,
      content_based_deduplication: false,
      redrive_policy: {
        dead_letter_target_arn: 'arn:message-queue:queue:test-dlq',
        max_receive_count: 2,
      },
    };

    dlqBatchedQueue = new InMemoryBatchedQueue();
    dlqQueue = new QueueInstance(dlqConfig, dlqBatchedQueue);

    mainBatchedQueue = new InMemoryBatchedQueue();
    mainQueue = new QueueInstance(mainConfig, mainBatchedQueue);

    // Set up DLQ callback to route to dlqQueue
    mainQueue.setDlqCallback(async (envelope) => {
      await dlqQueue.enqueueRaw(envelope);
    });
  });

  afterEach(async () => {
    await mainQueue.shutdown();
    await dlqQueue.shutdown();
  });

  it('should inspect DLQ messages without removing them', async () => {
    // Send a message to main queue
    await mainQueue.sendMessage({
      queue_name: 'test-main',
      message_body: 'test message 1',
    });

    // Fail it twice to send to DLQ
    for (let i = 0; i < 3; i++) {
      await mainQueue.receiveMessage({ queue_name: 'test-main' });
      await new Promise((resolve) => setTimeout(resolve, 1100)); // Wait for visibility timeout
    }

    // Inspect DLQ
    const dlqDepth = await mainQueue.getDLQDepth();
    console.log('DLQ depth:', dlqDepth);

    const messages = await mainQueue.inspectDLQ(10);
    console.log('Inspected messages:', messages);

    expect(messages).toHaveLength(1);
    expect(messages[0].body).toBe('test message 1');

    // Verify message is still in DLQ after inspect
    const messagesAgain = await mainQueue.inspectDLQ(10);
    expect(messagesAgain).toHaveLength(1);
  });

  it('should purge all messages from DLQ', async () => {
    // Send 3 messages and fail them to DLQ
    for (let i = 0; i < 3; i++) {
      await mainQueue.sendMessage({
        queue_name: 'test-main',
        message_body: `message ${i}`,
      });
    }

    // Fail all messages
    for (let attempt = 0; attempt < 3; attempt++) {
      await mainQueue.receiveMessage({
        queue_name: 'test-main',
        max_number_of_messages: 10,
      });
      await new Promise((resolve) => setTimeout(resolve, 1100));
    }

    // Verify 3 messages in DLQ
    const beforePurge = await mainQueue.inspectDLQ(10);
    expect(beforePurge).toHaveLength(3);

    // Purge DLQ
    const purgedCount = await mainQueue.purgeDLQ();

    expect(purgedCount).toBe(3);

    // Verify DLQ is empty
    const afterPurge = await mainQueue.inspectDLQ(10);
    expect(afterPurge).toHaveLength(0);

    // Verify queue attributes show 0 in DLQ
    const attrs = await mainQueue.getQueueAttributes({ queue_name: 'test-main' });
    expect(attrs.attributes.ApproximateNumberOfMessagesInDLQ).toBe('0');
  });

  it('should redrive single message by ID', async () => {
    // Send message and fail it to DLQ
    const sendResponse = await mainQueue.sendMessage({
      queue_name: 'test-main',
      message_body: 'test message',
    });

    const messageId = sendResponse.message_id;

    // Fail it 3 times
    for (let i = 0; i < 3; i++) {
      await mainQueue.receiveMessage({ queue_name: 'test-main' });
      await new Promise((resolve) => setTimeout(resolve, 1100));
    }

    // Verify in DLQ
    let dlqDepth = await mainQueue.getDLQDepth();
    expect(dlqDepth).toBe(1);

    // Redrive by ID
    const success = await mainQueue.redriveMessage(messageId);

    expect(success).toBe(true);

    // Verify DLQ is empty
    dlqDepth = await mainQueue.getDLQDepth();
    expect(dlqDepth).toBe(0);

    // Verify message is back in main queue
    const bq = mainBatchedQueue as any;
    expect(bq.pendingCount()).toBe(1);
  });

  it('should return false when redriving non-existent message', async () => {
    const success = await mainQueue.redriveMessage('non-existent-id');

    expect(success).toBe(false);
  });

  it('should handle purge of empty DLQ', async () => {
    const purgedCount = await mainQueue.purgeDLQ();

    expect(purgedCount).toBe(0);
  });

  it('should include DLQ depth in queue attributes', async () => {
    // Send and fail 2 messages
    for (let i = 0; i < 2; i++) {
      await mainQueue.sendMessage({
        queue_name: 'test-main',
        message_body: `message ${i}`,
      });
    }

    // Fail them to DLQ
    for (let attempt = 0; attempt < 3; attempt++) {
      await mainQueue.receiveMessage({
        queue_name: 'test-main',
        max_number_of_messages: 10,
      });
      await new Promise((resolve) => setTimeout(resolve, 1100));
    }

    const attrs = await mainQueue.getQueueAttributes({ queue_name: 'test-main' });

    expect(attrs.attributes.ApproximateNumberOfMessagesInDLQ).toBe('2');
  });

  it('should limit inspect to max_messages', async () => {
    // Send 5 messages to DLQ
    for (let i = 0; i < 5; i++) {
      await mainQueue.sendMessage({
        queue_name: 'test-main',
        message_body: `message ${i}`,
      });
    }

    // Fail all to DLQ
    for (let attempt = 0; attempt < 3; attempt++) {
      await mainQueue.receiveMessage({
        queue_name: 'test-main',
        max_number_of_messages: 10,
      });
      await new Promise((resolve) => setTimeout(resolve, 1100));
    }

    // Inspect with limit of 3
    const messages = await mainQueue.inspectDLQ(3);

    expect(messages.length).toBeLessThanOrEqual(3);
  });
});

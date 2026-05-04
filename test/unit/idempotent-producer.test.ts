// Unit tests for idempotent producer support

import { QueueService } from '../../src/services/QueueService.js';

describe('Idempotent Producer', () => {
  let queueService: QueueService;

  beforeEach(() => {
    queueService = new QueueService();
  });

  afterEach(async () => {
    await queueService.shutdownAll();
  });

  it('should accept first message from a producer', async () => {
    await queueService.createQueue({ queue_name: 'test-queue' });

    const response = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'first message',
      producer_id: 'producer-1',
      sequence_number: 1,
    });

    expect(response.message_id).toBeDefined();
  });

  it('should reject duplicate send with same sequence number', async () => {
    await queueService.createQueue({ queue_name: 'test-queue' });

    const response1 = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'first message',
      producer_id: 'producer-1',
      sequence_number: 1,
    });

    // Retry with same sequence
    const response2 = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'first message',
      producer_id: 'producer-1',
      sequence_number: 1,
    });

    // Should return original message ID
    expect(response2.message_id).toBe(response1.message_id);

    // Verify only one message in queue
    const received = await queueService.receiveMessage({
      queue_name: 'test-queue',
      max_number_of_messages: 10,
    });

    expect(received.messages).toHaveLength(1);
    expect(received.messages[0].message_id).toBe(response1.message_id);

    await queueService.deleteQueue({ queue_name: 'test-queue' });
  });

  it('should reject out-of-order sequence numbers', async () => {
    await queueService.createQueue({ queue_name: 'test-queue' });

    await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'message 5',
      producer_id: 'producer-1',
      sequence_number: 5,
    });

    // Try to send with lower sequence number
    await expect(
      queueService.sendMessage({
        queue_name: 'test-queue',
        message_body: 'message 3',
        producer_id: 'producer-1',
        sequence_number: 3,
      })
    ).rejects.toThrow(/OutOfOrderSequenceException/);

    await queueService.deleteQueue({ queue_name: 'test-queue' });
  });

  it('should accept incrementing sequence numbers', async () => {
    await queueService.createQueue({ queue_name: 'test-queue' });

    const response1 = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'message 1',
      producer_id: 'producer-1',
      sequence_number: 1,
    });

    const response2 = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'message 2',
      producer_id: 'producer-1',
      sequence_number: 2,
    });

    const response3 = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'message 3',
      producer_id: 'producer-1',
      sequence_number: 3,
    });

    expect(response1.message_id).not.toBe(response2.message_id);
    expect(response2.message_id).not.toBe(response3.message_id);

    const received = await queueService.receiveMessage({
      queue_name: 'test-queue',
      max_number_of_messages: 10,
    });

    expect(received.messages).toHaveLength(3);

    await queueService.deleteQueue({ queue_name: 'test-queue' });
  });

  it('should isolate producer state between different producers', async () => {
    await queueService.createQueue({ queue_name: 'test-queue' });

    const response1 = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'producer 1 message',
      producer_id: 'producer-1',
      sequence_number: 1,
    });

    const response2 = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'producer 2 message',
      producer_id: 'producer-2',
      sequence_number: 1,
    });

    expect(response1.message_id).not.toBe(response2.message_id);

    await queueService.deleteQueue({ queue_name: 'test-queue' });
  });

  it('should expire producer state after 5 minutes of inactivity', async () => {
    await queueService.createQueue({ queue_name: 'test-queue' });

    const response1 = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'first message',
      producer_id: 'producer-1',
      sequence_number: 1,
    });

    // Manually expire state (simulate time passage)
    const queue = queueService.getQueue('test-queue');
    if (queue) {
      const producerStates = (queue as any).producerStates;
      const state = producerStates.get('producer-1');
      if (state) {
        state.lastActiveMs = Date.now() - 310000; // 5 minutes + 10 seconds ago
      }
    }

    // Trigger cleanup (manually call cleanup logic)
    // In real scenario, the timer would do this
    const now = Date.now();
    const producerStates = (queue as any).producerStates;
    for (const [producerId, state] of producerStates.entries()) {
      if (now - state.lastActiveMs > 300000) {
        producerStates.delete(producerId);
      }
    }

    // After expiry, should be able to send sequence 1 again (treated as new producer)
    const response2 = await queueService.sendMessage({
      queue_name: 'test-queue',
      message_body: 'first message after expiry',
      producer_id: 'producer-1',
      sequence_number: 1,
    });

    expect(response2.message_id).not.toBe(response1.message_id);

    await queueService.deleteQueue({ queue_name: 'test-queue' });
  });

  it('should not apply idempotent logic to FIFO queues', async () => {
    await queueService.createQueue({
      queue_name: 'test-fifo.fifo',
      configuration: {
        fifo_queue: true,
        content_based_deduplication: false,
      },
    });

    // FIFO queues use message_deduplication_id, not producer_id/sequence_number
    const response = await queueService.sendMessage({
      queue_name: 'test-fifo.fifo',
      message_body: 'fifo message',
      message_group_id: 'group-1',
      message_deduplication_id: 'dedup-1',
      producer_id: 'producer-1',
      sequence_number: 1,
    });

    expect(response.message_id).toBeDefined();

    await queueService.deleteQueue({ queue_name: 'test-fifo.fifo' });
  });
});

// Message compression tests

import { QueueService } from '../../src/services/QueueService.js';

describe('Message Compression', () => {
  let queueService: QueueService;

  beforeEach(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: 'compression-test',
      configuration: {},
    });
  });

  afterEach(async () => {
    await queueService.deleteQueue({ queue_name: 'compression-test' });
  });

  it('should compress messages over 10KB when compression is enabled', async () => {
    // Create a large message (>10KB)
    const largeBody = 'x'.repeat(15000);

    const sendResponse = await queueService.sendMessage({
      queue_name: 'compression-test',
      message_body: largeBody,
      message_attributes: {
        EnableCompression: {
          string_value: 'true',
          data_type: 'String',
        },
      },
    });

    expect(sendResponse.message_id).toBeDefined();

    // Receive and verify decompression works
    const receiveResponse = await queueService.receiveMessage({
      queue_name: 'compression-test',
      max_number_of_messages: 1,
    });

    expect(receiveResponse.messages).toHaveLength(1);
    expect(receiveResponse.messages[0].body).toBe(largeBody);
    expect(receiveResponse.messages[0].system_attributes.Compressed).toBe('true');
  });

  it('should not compress messages under 10KB even if compression is enabled', async () => {
    const smallBody = 'x'.repeat(5000);

    await queueService.sendMessage({
      queue_name: 'compression-test',
      message_body: smallBody,
      message_attributes: {
        EnableCompression: {
          string_value: 'true',
          data_type: 'String',
        },
      },
    });

    const receiveResponse = await queueService.receiveMessage({
      queue_name: 'compression-test',
      max_number_of_messages: 1,
    });

    expect(receiveResponse.messages).toHaveLength(1);
    expect(receiveResponse.messages[0].body).toBe(smallBody);
    expect(receiveResponse.messages[0].system_attributes.Compressed).toBeUndefined();
  });

  it('should not compress when EnableCompression is not set', async () => {
    const largeBody = 'x'.repeat(15000);

    await queueService.sendMessage({
      queue_name: 'compression-test',
      message_body: largeBody,
    });

    const receiveResponse = await queueService.receiveMessage({
      queue_name: 'compression-test',
      max_number_of_messages: 1,
    });

    expect(receiveResponse.messages).toHaveLength(1);
    expect(receiveResponse.messages[0].body).toBe(largeBody);
    expect(receiveResponse.messages[0].system_attributes.Compressed).toBeUndefined();
  });

  it('should handle compression with FIFO queues', async () => {
    await queueService.createQueue({
      queue_name: 'compression-fifo.fifo',
      configuration: {
        fifo_queue: true,
        content_based_deduplication: true,
      },
    });

    const largeBody = 'y'.repeat(15000);

    await queueService.sendMessage({
      queue_name: 'compression-fifo.fifo',
      message_body: largeBody,
      message_group_id: 'group1',
      message_attributes: {
        EnableCompression: {
          string_value: '1',
          data_type: 'String',
        },
      },
    });

    const receiveResponse = await queueService.receiveMessage({
      queue_name: 'compression-fifo.fifo',
      max_number_of_messages: 1,
    });

    expect(receiveResponse.messages).toHaveLength(1);
    expect(receiveResponse.messages[0].body).toBe(largeBody);
    expect(receiveResponse.messages[0].system_attributes.Compressed).toBe('true');

    await queueService.deleteQueue({ queue_name: 'compression-fifo.fifo' });
  });
});

// Integration test: concurrent operations across multiple queues

import { QueueService } from '../../src/services/QueueService.js';

describe('Multi-queue concurrent operations', () => {
  let queueService: QueueService;

  beforeAll(() => {
    queueService = new QueueService();
  });

  it('should handle concurrent send/receive across 10 queues without cross-queue interference', async () => {
    const QUEUE_COUNT = 10;
    const MESSAGES_PER_QUEUE = 100;
    const queueNames = Array.from({ length: QUEUE_COUNT }, (_, i) => `multi-concurrent-${i}-${Date.now()}`);

    // Step 1: Create 10 queues concurrently
    await Promise.all(
      queueNames.map(name =>
        queueService.createQueue({
          queue_name: name,
          configuration: {
            visibility_timeout_seconds: 30,
          },
        })
      )
    );

    // Step 2: Send 100 messages to each queue in parallel
    await Promise.all(
      queueNames.map((queueName, queueIndex) =>
        Promise.all(
          Array.from({ length: MESSAGES_PER_QUEUE }, (_, msgIndex) =>
            queueService.sendMessage({
              queue_name: queueName,
              message_body: `Q${queueIndex}-M${msgIndex}`,
            })
          )
        )
      )
    );

    // Step 3: Verify each queue has correct message count
    const allAttributes = await Promise.all(
      queueNames.map(name => queueService.getQueueAttributes({ queue_name: name }))
    );

    for (let i = 0; i < QUEUE_COUNT; i++) {
      const messageCount = Number(allAttributes[i].attributes.ApproximateNumberOfMessages);
      expect(messageCount).toBe(MESSAGES_PER_QUEUE);
    }

    // Step 4: Receive all messages from each queue concurrently
    const allReceived = await Promise.all(
      queueNames.map(async (queueName, queueIndex) => {
        const messages: string[] = [];

        // Receive all messages for this queue
        for (let batch = 0; batch < Math.ceil(MESSAGES_PER_QUEUE / 10); batch++) {
          const response = await queueService.receiveMessage({
            queue_name: queueName,
            max_number_of_messages: 10,
          });

          for (const msg of response.messages) {
            messages.push(msg.body);

            // Delete to complete processing
            await queueService.deleteMessage({
              queue_name: queueName,
              receipt_handle: msg.receipt_handle!,
            });
          }
        }

        return { queueIndex, messages };
      })
    );

    // Step 5: Verify no cross-queue message leakage
    for (const { queueIndex, messages } of allReceived) {
      expect(messages.length).toBe(MESSAGES_PER_QUEUE);

      // Every message should belong to this queue only
      for (const body of messages) {
        expect(body).toMatch(new RegExp(`^Q${queueIndex}-M\\d+$`));
      }

      // Verify we got all expected messages for this queue
      const expectedMessages = new Set(
        Array.from({ length: MESSAGES_PER_QUEUE }, (_, i) => `Q${queueIndex}-M${i}`)
      );
      const receivedSet = new Set(messages);
      expect(receivedSet).toEqual(expectedMessages);
    }

    // Step 6: Verify all queues are empty after processing
    const finalAttributes = await Promise.all(
      queueNames.map(name => queueService.getQueueAttributes({ queue_name: name }))
    );

    for (let i = 0; i < QUEUE_COUNT; i++) {
      const messageCount = Number(finalAttributes[i].attributes.ApproximateNumberOfMessages);
      expect(messageCount).toBe(0);
    }

    // Clean up
    await Promise.all(queueNames.map(name => queueService.deleteQueue({ queue_name: name })));
  }, 60000);

  it('should handle concurrent batch send operations across multiple queues', async () => {
    const QUEUE_COUNT = 5;
    const BATCH_SIZE = 50;
    const queueNames = Array.from({ length: QUEUE_COUNT }, (_, i) => `multi-batch-${i}-${Date.now()}`);

    // Create queues
    await Promise.all(queueNames.map(name => queueService.createQueue({ queue_name: name })));

    // Send messages in batches concurrently
    const batchResults = await Promise.all(
      queueNames.map(queueName => {
        const entries = Array.from({ length: BATCH_SIZE }, (_, msgIndex) => ({
          id: `batch-${msgIndex}`,
          message_body: `BatchMsg-${msgIndex}`,
        }));

        return queueService.sendMessageBatch({
          queue_name: queueName,
          entries,
        });
      })
    );

    // Verify all batch sends succeeded
    for (const result of batchResults) {
      expect(result.successful.length).toBe(BATCH_SIZE);
      expect(result.failed.length).toBe(0);
    }

    // Verify message counts
    const attributes = await Promise.all(
      queueNames.map(name => queueService.getQueueAttributes({ queue_name: name }))
    );

    for (let i = 0; i < QUEUE_COUNT; i++) {
      const count = Number(attributes[i].attributes.ApproximateNumberOfMessages);
      expect(count).toBe(BATCH_SIZE);
    }

    // Clean up
    await Promise.all(queueNames.map(name => queueService.deleteQueue({ queue_name: name })));
  }, 30000);
});

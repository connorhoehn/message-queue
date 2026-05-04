// Performance benchmarks for message throughput

import { QueueService } from '../../src/services/QueueService.js';

describe('Message Throughput Benchmarks', () => {
  let queueService: QueueService;
  const queueName = 'benchmark-queue';

  beforeAll(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: queueName,
      configuration: {
        visibility_timeout_seconds: 30,
        message_retention_period_seconds: 3600,
      },
    });
  });

  afterAll(async () => {
    await queueService.deleteQueue({ queue_name: queueName });
  });

  it('benchmark: single message send throughput', async () => {
    const messageCount = 1000;
    const startTime = Date.now();

    for (let i = 0; i < messageCount; i++) {
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: `Test message ${i}`,
      });
    }

    const endTime = Date.now();
    const durationMs = endTime - startTime;
    const throughput = (messageCount / durationMs) * 1000; // messages per second

    console.log(`\n=== Single Message Send Benchmark ===`);
    console.log(`Messages: ${messageCount}`);
    console.log(`Duration: ${durationMs}ms`);
    console.log(`Throughput: ${throughput.toFixed(2)} messages/second`);
    console.log(`Latency (avg): ${(durationMs / messageCount).toFixed(2)}ms per message\n`);

    // Assert reasonable performance (adjust based on hardware)
    expect(throughput).toBeGreaterThan(100); // At least 100 msg/s
  }, 30000);

  it('benchmark: batch message send throughput', async () => {
    const batchCount = 100;
    const batchSize = 10;
    const totalMessages = batchCount * batchSize;
    const startTime = Date.now();

    for (let i = 0; i < batchCount; i++) {
      const entries = Array.from({ length: batchSize }, (_, j) => ({
        id: `${i}-${j}`,
        message_body: `Batch message ${i}-${j}`,
      }));

      await queueService.sendMessageBatch({
        queue_name: queueName,
        entries,
      });
    }

    const endTime = Date.now();
    const durationMs = endTime - startTime;
    const throughput = (totalMessages / durationMs) * 1000;

    console.log(`\n=== Batch Message Send Benchmark ===`);
    console.log(`Batches: ${batchCount} (${batchSize} msgs each)`);
    console.log(`Total Messages: ${totalMessages}`);
    console.log(`Duration: ${durationMs}ms`);
    console.log(`Throughput: ${throughput.toFixed(2)} messages/second`);
    console.log(`Latency (avg): ${(durationMs / batchCount).toFixed(2)}ms per batch\n`);

    expect(throughput).toBeGreaterThan(500); // Batching should be faster
  }, 30000);

  it('benchmark: message receive throughput', async () => {
    // Pre-populate queue
    const messageCount = 500;
    const entries = Array.from({ length: messageCount }, (_, i) => ({
      id: `${i}`,
      message_body: `Receive test ${i}`,
    }));

    // Send in batches of 10
    for (let i = 0; i < messageCount / 10; i++) {
      await queueService.sendMessageBatch({
        queue_name: queueName,
        entries: entries.slice(i * 10, (i + 1) * 10),
      });
    }

    // Benchmark receiving
    const startTime = Date.now();
    let received = 0;

    while (received < messageCount) {
      const response = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 10,
        visibility_timeout_seconds: 1,
      });

      if (response.messages && response.messages.length > 0) {
        received += response.messages.length;

        // Delete messages
        for (const message of response.messages) {
          if (message.receipt_handle) {
            await queueService.deleteMessage({
              queue_name: queueName,
              receipt_handle: message.receipt_handle,
            });
          }
        }
      }
    }

    const endTime = Date.now();
    const durationMs = endTime - startTime;
    const throughput = (messageCount / durationMs) * 1000;

    console.log(`\n=== Message Receive Benchmark ===`);
    console.log(`Messages: ${messageCount}`);
    console.log(`Duration: ${durationMs}ms`);
    console.log(`Throughput: ${throughput.toFixed(2)} messages/second`);
    console.log(`Latency (avg): ${(durationMs / messageCount).toFixed(2)}ms per message\n`);

    expect(throughput).toBeGreaterThan(50); // Receive + delete is slower
  }, 60000);

  it('benchmark: message delete throughput', async () => {
    // Pre-populate and receive messages
    const messageCount = 500;
    const entries = Array.from({ length: messageCount }, (_, i) => ({
      id: `${i}`,
      message_body: `Delete test ${i}`,
    }));

    // Send in batches
    for (let i = 0; i < messageCount / 10; i++) {
      await queueService.sendMessageBatch({
        queue_name: queueName,
        entries: entries.slice(i * 10, (i + 1) * 10),
      });
    }

    // Receive all messages to get receipt handles
    const receiptHandles: string[] = [];
    while (receiptHandles.length < messageCount) {
      const response = await queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 10,
        visibility_timeout_seconds: 60,
      });

      if (response.messages && response.messages.length > 0) {
        for (const message of response.messages) {
          if (message.receipt_handle) {
            receiptHandles.push(message.receipt_handle);
          }
        }
      }
    }

    // Benchmark deletes
    const startTime = Date.now();

    for (const receiptHandle of receiptHandles) {
      await queueService.deleteMessage({
        queue_name: queueName,
        receipt_handle: receiptHandle,
      });
    }

    const endTime = Date.now();
    const durationMs = endTime - startTime;
    const throughput = (messageCount / durationMs) * 1000;

    console.log(`\n=== Message Delete Benchmark ===`);
    console.log(`Messages: ${messageCount}`);
    console.log(`Duration: ${durationMs}ms`);
    console.log(`Throughput: ${throughput.toFixed(2)} deletes/second`);
    console.log(`Latency (avg): ${(durationMs / messageCount).toFixed(2)}ms per delete\n`);

    expect(throughput).toBeGreaterThan(100);
  }, 60000);

  it('benchmark: concurrent consumers (2 consumers)', async () => {
    const messageCount = 200;
    const consumerCount = 2;

    // Pre-populate queue
    const entries = Array.from({ length: messageCount }, (_, i) => ({
      id: `${i}`,
      message_body: `Concurrent test ${i}`,
    }));

    for (let i = 0; i < messageCount / 10; i++) {
      await queueService.sendMessageBatch({
        queue_name: queueName,
        entries: entries.slice(i * 10, (i + 1) * 10),
      });
    }

    const startTime = Date.now();
    let totalReceived = 0;

    // Simulate concurrent consumers
    const consumers = Array.from({ length: consumerCount }, async () => {
      let received = 0;
      while (totalReceived < messageCount) {
        const response = await queueService.receiveMessage({
          queue_name: queueName,
          max_messages: 5,
          visibility_timeout_seconds: 1,
        });

        if (response.messages && response.messages.length > 0) {
          received += response.messages.length;
          totalReceived += response.messages.length;

          // Delete messages
          for (const message of response.messages) {
            if (message.receipt_handle) {
              await queueService.deleteMessage({
                queue_name: queueName,
                receipt_handle: message.receipt_handle,
              });
            }
          }
        }

        if (response.messages?.length === 0) {
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
      }
      return received;
    });

    const results = await Promise.all(consumers);
    const endTime = Date.now();
    const durationMs = endTime - startTime;
    const throughput = (messageCount / durationMs) * 1000;

    console.log(`\n=== Concurrent Consumers Benchmark ===`);
    console.log(`Consumers: ${consumerCount}`);
    console.log(`Total Messages: ${messageCount}`);
    console.log(`Distribution: ${results.join(', ')}`);
    console.log(`Duration: ${durationMs}ms`);
    console.log(`Throughput: ${throughput.toFixed(2)} messages/second`);
    console.log(`Per-consumer throughput: ${(throughput / consumerCount).toFixed(2)} messages/second\n`);

    expect(throughput).toBeGreaterThan(50);
  }, 60000);

  it('benchmark: large message payload (128KB)', async () => {
    const messageCount = 100;
    const payloadSize = 128 * 1024; // 128KB
    const largePayload = 'x'.repeat(payloadSize);

    const startTime = Date.now();

    for (let i = 0; i < messageCount; i++) {
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: largePayload,
      });
    }

    const endTime = Date.now();
    const durationMs = endTime - startTime;
    const throughput = (messageCount / durationMs) * 1000;
    const mbPerSecond = ((messageCount * payloadSize) / durationMs / 1024 / 1024) * 1000;

    console.log(`\n=== Large Message Benchmark ===`);
    console.log(`Messages: ${messageCount}`);
    console.log(`Payload Size: ${(payloadSize / 1024).toFixed(0)}KB`);
    console.log(`Duration: ${durationMs}ms`);
    console.log(`Throughput: ${throughput.toFixed(2)} messages/second`);
    console.log(`Bandwidth: ${mbPerSecond.toFixed(2)} MB/second\n`);

    expect(throughput).toBeGreaterThan(10); // Lower threshold for large messages
  }, 60000);
});

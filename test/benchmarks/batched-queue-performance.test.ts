/**
 * Benchmark: BatchedQueue throughput for enqueueBatch/leaseBatch operations
 *
 * Measures ops/sec for core queue primitives to establish performance baseline.
 */

import { InMemoryBatchedQueue, Envelope } from 'distributed-core/messaging-queue';

interface BenchMessage {
  id: string;
  body: string;
  timestamp: number;
}

function generateMessages(count: number, offset = 0): Array<Envelope<BenchMessage>> {
  return Array.from({ length: count }, (_, i) => ({
    id: `msg-${offset + i}`,
    body: {
      id: `msg-${offset + i}`,
      body: `Benchmark message ${offset + i}`,
      timestamp: Date.now(),
    },
    attributes: {},
    enqueuedAtMs: Date.now(),
    attemptCount: 0,
  }));
}

describe('BatchedQueue Performance Benchmarks', () => {
  let queue: InMemoryBatchedQueue<BenchMessage>;

  beforeEach(() => {
    queue = new InMemoryBatchedQueue<BenchMessage>();
  });

  it('should measure enqueueBatch throughput (single large batch)', async () => {
    const messageCount = 10000;
    const messages = generateMessages(messageCount);

    const startTime = performance.now();
    await queue.enqueueBatch(messages);
    const endTime = performance.now();

    const durationMs = endTime - startTime;
    const opsPerSec = (messageCount / durationMs) * 1000;

    console.log(`\n📊 enqueueBatch (${messageCount} messages):`);
    console.log(`   Duration: ${durationMs.toFixed(2)}ms`);
    console.log(`   Throughput: ${opsPerSec.toFixed(0)} ops/sec`);

    // Performance expectation: should handle >20k ops/sec for in-memory queue
    expect(durationMs).toBeLessThan(500);
  });

  it('should measure enqueueBatch throughput (multiple small batches)', async () => {
    const batchSize = 100;
    const batchCount = 100;
    const totalMessages = batchSize * batchCount;

    const startTime = performance.now();
    for (let i = 0; i < batchCount; i++) {
      const messages = generateMessages(batchSize, i * batchSize);
      await queue.enqueueBatch(messages);
    }
    const endTime = performance.now();

    const durationMs = endTime - startTime;
    const opsPerSec = (totalMessages / durationMs) * 1000;

    console.log(`\n📊 enqueueBatch (${batchCount} batches × ${batchSize} messages):`);
    console.log(`   Duration: ${durationMs.toFixed(2)}ms`);
    console.log(`   Throughput: ${opsPerSec.toFixed(0)} ops/sec`);

    expect(durationMs).toBeLessThan(1000);
  });

  it('should measure completeBatch throughput', async () => {
    const messageCount = 5000;
    const messages = generateMessages(messageCount);
    await queue.enqueueBatch(messages);

    const batchSize = 100;
    const leaseTimeoutMs = 30000;
    const leases: string[] = [];

    // Lease all messages
    while (leases.length < messageCount) {
      const batch = await queue.leaseBatch('worker', {
        maxItems: batchSize,
        leaseTimeoutMs,
      });
      if (batch.length === 0) break;
      leases.push(...batch.map(l => l.id));
    }

    const startTime = performance.now();
    for (let i = 0; i < leases.length; i += batchSize) {
      const batchIds = leases.slice(i, i + batchSize);
      await queue.completeBatch(batchIds);
    }
    const endTime = performance.now();

    const durationMs = endTime - startTime;
    const opsPerSec = (leases.length / durationMs) * 1000;

    console.log(`\n📊 completeBatch (${leases.length} messages, ${batchSize} per batch):`);
    console.log(`   Duration: ${durationMs.toFixed(2)}ms`);
    console.log(`   Throughput: ${opsPerSec.toFixed(0)} ops/sec`);

    expect(durationMs).toBeLessThan(500);
  });

  it('should measure nackBatch throughput', async () => {
    const messageCount = 5000;
    const messages = generateMessages(messageCount);
    await queue.enqueueBatch(messages);

    const batchSize = 100;
    const leaseTimeoutMs = 30000;
    const leases: string[] = [];

    // Lease all messages
    while (leases.length < messageCount) {
      const batch = await queue.leaseBatch('worker', {
        maxItems: batchSize,
        leaseTimeoutMs,
      });
      if (batch.length === 0) break;
      leases.push(...batch.map(l => l.id));
    }

    const startTime = performance.now();
    for (let i = 0; i < leases.length; i += batchSize) {
      const batchIds = leases.slice(i, i + batchSize);
      await queue.nackBatch(batchIds);
    }
    const endTime = performance.now();

    const durationMs = endTime - startTime;
    const opsPerSec = (leases.length / durationMs) * 1000;

    console.log(`\n📊 nackBatch (${leases.length} messages, ${batchSize} per batch):`);
    console.log(`   Duration: ${durationMs.toFixed(2)}ms`);
    console.log(`   Throughput: ${opsPerSec.toFixed(0)} ops/sec`);

    expect(durationMs).toBeLessThan(500);
  });

  it('should measure mixed workload (enqueue + lease + complete)', async () => {
    const iterations = 50;
    const batchSize = 100;
    const totalMessages = iterations * batchSize;

    const startTime = performance.now();
    for (let i = 0; i < iterations; i++) {
      // Enqueue batch
      const messages = generateMessages(batchSize, i * batchSize);
      await queue.enqueueBatch(messages);

      // Lease batch
      const leases = await queue.leaseBatch('worker', {
        maxItems: batchSize,
        leaseTimeoutMs: 30000,
      });

      // Complete batch
      await queue.completeBatch(leases.map(l => l.id));
    }
    const endTime = performance.now();

    const durationMs = endTime - startTime;
    const opsPerSec = (totalMessages / durationMs) * 1000;

    console.log(`\n📊 Mixed workload (${iterations} iterations × ${batchSize} messages):`);
    console.log(`   Duration: ${durationMs.toFixed(2)}ms`);
    console.log(`   Throughput: ${opsPerSec.toFixed(0)} ops/sec (enqueue+lease+complete)`);

    expect(durationMs).toBeLessThan(1000);
  });
});

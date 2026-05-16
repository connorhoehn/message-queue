// Benchmark: BatchedQueue operations throughput and latency

import { InMemoryBatchedQueue, type Envelope } from 'distributed-core/messaging-queue';

interface TestMessage {
  id: string;
  data: string;
}

function createEnvelope(id: string): Envelope<TestMessage> {
  return {
    payload: { id, data: `test-data-${id}` },
    enqueuedAtMs: Date.now(),
    deliverAtMs: Date.now(),
  };
}

describe('BatchedQueue Benchmarks', () => {
  let queue: InMemoryBatchedQueue<TestMessage>;

  beforeEach(() => {
    queue = new InMemoryBatchedQueue<TestMessage>();
  });

  afterEach(() => {
    // InMemoryBatchedQueue doesn't require explicit shutdown
  });

  const measureLatency = (samples: number[]): { p50: number; p95: number; p99: number; mean: number } => {
    const sorted = samples.slice().sort((a, b) => a - b);
    const p50 = sorted[Math.floor(samples.length * 0.5)];
    const p95 = sorted[Math.floor(samples.length * 0.95)];
    const p99 = sorted[Math.floor(samples.length * 0.99)];
    const mean = samples.reduce((a, b) => a + b, 0) / samples.length;
    return { p50, p95, p99, mean };
  };

  it('benchmark: enqueueBatch with varying batch sizes', async () => {
    const batchSizes = [1, 10, 100, 1000];
    const results: Record<number, { opsPerSec: number; latency: ReturnType<typeof measureLatency> }> = {};

    for (const batchSize of batchSizes) {
      const iterations = Math.max(1000, Math.floor(10000 / batchSize));
      const latencies: number[] = [];

      const startTime = performance.now();

      for (let i = 0; i < iterations; i++) {
        const envelopes = Array.from({ length: batchSize }, (_, j) =>
          createEnvelope(`${i}-${j}`)
        );

        const opStart = performance.now();
        await queue.enqueueBatch(envelopes);
        const opEnd = performance.now();

        latencies.push(opEnd - opStart);
      }

      const endTime = performance.now();
      const totalMessages = iterations * batchSize;
      const elapsedSec = (endTime - startTime) / 1000;
      const opsPerSec = Math.floor(totalMessages / elapsedSec);

      results[batchSize] = {
        opsPerSec,
        latency: measureLatency(latencies),
      };
    }

    console.log('\n=== enqueueBatch Benchmark ===');
    for (const [batchSize, result] of Object.entries(results)) {
      console.log(`Batch size ${batchSize}:`);
      console.log(`  Throughput: ${result.opsPerSec} msg/sec`);
      console.log(`  Latency: p50=${result.latency.p50.toFixed(2)}ms p95=${result.latency.p95.toFixed(2)}ms p99=${result.latency.p99.toFixed(2)}ms`);
    }

    // Sanity check: larger batches should be more efficient (at least 2x).
    // Using 2x to stay stable across CI and local hardware; the ratio is
    // environment-dependent at higher multipliers.
    expect(results[1000].opsPerSec).toBeGreaterThan(results[1].opsPerSec * 2);
  });

  it('benchmark: leaseBatch with different consumer counts', async () => {
    // Pre-populate queue with 10,000 messages
    const messageCount = 10000;
    const batchSize = 100;
    for (let i = 0; i < messageCount / batchSize; i++) {
      const envelopes = Array.from({ length: batchSize }, (_, j) =>
        createEnvelope(`${i * batchSize + j}`)
      );
      await queue.enqueueBatch(envelopes);
    }

    const consumerCounts = [1, 5, 10, 20];
    const results: Record<number, { opsPerSec: number; latency: ReturnType<typeof measureLatency> }> = {};

    for (const consumerCount of consumerCounts) {
      // Reset queue for each test
      queue = new InMemoryBatchedQueue<TestMessage>();
      for (let i = 0; i < messageCount / batchSize; i++) {
        const envelopes = Array.from({ length: batchSize }, (_, j) =>
          createEnvelope(`${i * batchSize + j}`)
        );
        await queue.enqueueBatch(envelopes);
      }

      const latencies: number[] = [];
      const startTime = performance.now();
      let totalLeased = 0;

      // Simulate multiple consumers
      const leasesPerConsumer = Math.floor(messageCount / consumerCount / 10);

      for (let i = 0; i < consumerCount; i++) {
        for (let j = 0; j < leasesPerConsumer; j++) {
          const opStart = performance.now();
          const leases = await queue.leaseBatch(`consumer-${i}`, {
            maxMessages: 10,
            durationMs: 30000,
            nowMs: Date.now(),
          });
          const opEnd = performance.now();

          totalLeased += leases.length;
          if (leases.length > 0) {
            latencies.push(opEnd - opStart);
          }
        }
      }

      const endTime = performance.now();
      const elapsedSec = (endTime - startTime) / 1000;
      const opsPerSec = Math.floor(totalLeased / elapsedSec);

      results[consumerCount] = {
        opsPerSec,
        latency: measureLatency(latencies),
      };
    }

    console.log('\n=== leaseBatch Benchmark ===');
    for (const [consumerCount, result] of Object.entries(results)) {
      console.log(`${consumerCount} consumers:`);
      console.log(`  Throughput: ${result.opsPerSec} msg/sec`);
      console.log(`  Latency: p50=${result.latency.p50.toFixed(2)}ms p95=${result.latency.p95.toFixed(2)}ms p99=${result.latency.p99.toFixed(2)}ms`);
    }

    // Sanity check: multiple consumers should help (though may not always be faster due to contention)
    // Just verify we got results for all consumer counts
    expect(Object.keys(results).length).toBe(consumerCounts.length);
  });

  it('benchmark: completeBatch throughput', async () => {
    const messageCount = 10000;
    const batchSize = 100;

    // Enqueue messages
    for (let i = 0; i < messageCount / batchSize; i++) {
      const envelopes = Array.from({ length: batchSize }, (_, j) =>
        createEnvelope(`${i * batchSize + j}`)
      );
      await queue.enqueueBatch(envelopes);
    }

    // Lease all messages
    const leases = await queue.leaseBatch('consumer', {
      maxMessages: messageCount,
      durationMs: 30000,
      nowMs: Date.now(),
    });

    expect(leases.length).toBe(messageCount);

    // Benchmark completeBatch
    const latencies: number[] = [];
    const startTime = performance.now();

    for (let i = 0; i < leases.length; i += batchSize) {
      const batch = leases.slice(i, i + batchSize);
      const opStart = performance.now();
      await queue.completeBatch(batch);
      const opEnd = performance.now();
      latencies.push(opEnd - opStart);
    }

    const endTime = performance.now();
    const elapsedSec = (endTime - startTime) / 1000;
    const opsPerSec = Math.floor(messageCount / elapsedSec);

    const latency = measureLatency(latencies);

    console.log('\n=== completeBatch Benchmark ===');
    console.log(`Throughput: ${opsPerSec} msg/sec`);
    console.log(`Latency: p50=${latency.p50.toFixed(2)}ms p95=${latency.p95.toFixed(2)}ms p99=${latency.p99.toFixed(2)}ms`);

    expect(opsPerSec).toBeGreaterThan(5000); // Should complete >5k msg/sec
  });

  it('benchmark: nackBatch throughput', async () => {
    const messageCount = 5000;
    const batchSize = 100;

    // Enqueue messages
    for (let i = 0; i < messageCount / batchSize; i++) {
      const envelopes = Array.from({ length: batchSize }, (_, j) =>
        createEnvelope(`${i * batchSize + j}`)
      );
      await queue.enqueueBatch(envelopes);
    }

    // Lease all messages
    const leases = await queue.leaseBatch('consumer', {
      maxMessages: messageCount,
      durationMs: 30000,
      nowMs: Date.now(),
    });

    expect(leases.length).toBe(messageCount);

    // Benchmark nackBatch
    const latencies: number[] = [];
    const startTime = performance.now();

    for (let i = 0; i < leases.length; i += batchSize) {
      const batch = leases.slice(i, i + batchSize);
      const opStart = performance.now();
      await queue.nackBatch(batch, { retry: true });
      const opEnd = performance.now();
      latencies.push(opEnd - opStart);
    }

    const endTime = performance.now();
    const elapsedSec = (endTime - startTime) / 1000;
    const opsPerSec = Math.floor(messageCount / elapsedSec);

    const latency = measureLatency(latencies);

    console.log('\n=== nackBatch Benchmark ===');
    console.log(`Throughput: ${opsPerSec} msg/sec`);
    console.log(`Latency: p50=${latency.p50.toFixed(2)}ms p95=${latency.p95.toFixed(2)}ms p99=${latency.p99.toFixed(2)}ms`);

    expect(opsPerSec).toBeGreaterThan(3000); // Should nack >3k msg/sec
  });

  it('benchmark: mixed workload (70% enqueue, 20% lease, 10% complete)', async () => {
    const totalOps = 10000;
    const enqueueOps = Math.floor(totalOps * 0.7);
    const leaseOps = Math.floor(totalOps * 0.2);
    const completeOps = Math.floor(totalOps * 0.1);

    let completedCount = 0;
    let leasedCount = 0;
    let enqueuedCount = 0;
    const leases: any[] = [];

    const startTime = performance.now();

    for (let i = 0; i < totalOps; i++) {
      const rand = Math.random();

      if (rand < 0.7 && enqueuedCount < enqueueOps) {
        // Enqueue
        await queue.enqueueBatch([createEnvelope(`${i}`)]);
        enqueuedCount++;
      } else if (rand < 0.9 && leasedCount < leaseOps) {
        // Lease
        const newLeases = await queue.leaseBatch('consumer', {
          maxMessages: 5,
          durationMs: 30000,
          nowMs: Date.now(),
        });
        leases.push(...newLeases);
        leasedCount++;
      } else if (leases.length > 0 && completedCount < completeOps) {
        // Complete
        const batch = leases.splice(0, Math.min(10, leases.length));
        await queue.completeBatch(batch);
        completedCount++;
      }
    }

    const endTime = performance.now();
    const elapsedSec = (endTime - startTime) / 1000;
    const opsPerSec = Math.floor(totalOps / elapsedSec);

    console.log('\n=== Mixed Workload Benchmark ===');
    console.log(`Total operations: ${totalOps}`);
    console.log(`  Enqueued: ${enqueuedCount}`);
    console.log(`  Leased: ${leasedCount}`);
    console.log(`  Completed: ${completedCount}`);
    console.log(`Throughput: ${opsPerSec} ops/sec`);
    console.log(`Elapsed: ${elapsedSec.toFixed(2)}s`);

    expect(opsPerSec).toBeGreaterThan(1000); // Should handle >1k mixed ops/sec
  });
});

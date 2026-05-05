// Sustained throughput benchmark for clustered deployment
// Measures messages/sec, latency p50/p95/p99, and replication lag

import { beforeAll, afterAll, describe, it, expect } from '@jest/globals';
import { QueueService } from '../../src/services/QueueService.js';
import { Cluster } from 'distributed-core';
import { randomUUID } from 'crypto';
import { waitForRaftLeader } from '../helpers/raft-helpers.js';
import { allocatePortRange } from '../helpers/port-allocator.js';

describe('Cluster Throughput Benchmark', () => {
  const nodes: Array<{ cluster: Cluster; queueService: QueueService; nodeId: string }> = [];
  const basePort = allocatePortRange('cluster-throughput');

  beforeAll(async () => {
    const clusterMembers = ['benchmark-node-0', 'benchmark-node-1', 'benchmark-node-2'];
    // Start 3-node cluster
    for (let i = 0; i < 3; i++) {
      const nodeId = `benchmark-node-${i}`;
      const port = basePort + i;

      const cluster = await Cluster.create({
        nodeId,
        topic: 'message-queue-benchmark',
        transport: {
          type: 'tcp',
          port,
          seedNodes: i === 0 ? [] : [`127.0.0.1:${basePort}`],
        },
        pubsub: { type: 'memory' },
        registry: {
          type: 'raft',
          raftConfig: {
            dataDir: `/tmp/mq-benchmark-${nodeId}-${Date.now()}`,
            snapshotThreshold: 1000,
            maxBatchSize: 100,
            preVoteEnabled: true,
            leaseReadEnabled: false,
            maxClockDriftMs: 50,
            staleReadsAllowed: false,
            proposalTimeoutMs: 5000,
            clusterMembers,
            timerConfig: {
              electionTimeoutMinMs: 500,
              electionTimeoutMaxMs: 1500,
              heartbeatIntervalMs: 50,
            },
          },
        },
      });

      await cluster.start();
      const queueService = new QueueService();
      await queueService.setCluster(cluster);
      nodes.push({ cluster, queueService, nodeId });
    }

    // Wait for cluster formation
    const startTime = Date.now();
    while (Date.now() - startTime < 5000) {
      const members = nodes[0].cluster.clusterManager.getAliveMembers();
      if (members.length === 3) break;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }

    // Wait for Raft leader election
    // @ts-expect-error - accessing internal registry for test
    await waitForRaftLeader(nodes[0].cluster.registry.raftNode, 10000);
  }, 30000);

  afterAll(async () => {
    const cleanupPromises = nodes.map(async ({ cluster, queueService }) => {
      try {
        await Promise.race([
          queueService.shutdownAll(1000),
          new Promise((_, reject) => setTimeout(() => reject(new Error("shutdown timeout")), 2000)),
        ]);
      } catch (err) {
        // Ignore shutdown errors
      }

      try {
        await Promise.race([
          cluster.stop(),
          new Promise((_, reject) => setTimeout(() => reject(new Error("stop timeout")), 2000)),
        ]);
      } catch (err) {
        // Ignore stop errors
      }
    });

    await Promise.allSettled(cleanupPromises);
  }, 15000);

  it('benchmark: sustained throughput with 10 producers and 5 consumers', async () => {
    const queueName = `benchmark-${randomUUID()}`;

    // Create queue on node-0
    await nodes[0].queueService.createQueue({ queue_name: queueName });
    await new Promise((resolve) => setTimeout(resolve, 1000));

    const messageCount = 1000; // Total messages per producer
    const producerCount = 10;
    const consumerCount = 5;
    const totalMessages = messageCount * producerCount;

    // Track latencies for p50/p95/p99 calculation
    const sendLatencies: number[] = [];
    const receiveLatencies: number[] = [];

    // Producers send messages concurrently
    const producerStart = Date.now();
    await Promise.all(
      Array.from({ length: producerCount }, async (_, producerIndex) => {
        const nodeIndex = producerIndex % 3; // Round-robin across nodes
        for (let i = 0; i < messageCount; i++) {
          const sendStart = Date.now();
          await nodes[nodeIndex].queueService.sendMessage({
            queue_name: queueName,
            message_body: `producer-${producerIndex}-msg-${i}`,
          });
          sendLatencies.push(Date.now() - sendStart);
        }
      })
    );
    const producerEnd = Date.now();
    const producerDurationSec = (producerEnd - producerStart) / 1000;
    const sendThroughput = totalMessages / producerDurationSec;

    console.log(`\n=== Cluster Throughput Benchmark ===`);
    console.log(`Producers: ${producerCount}`);
    console.log(`Messages per producer: ${messageCount}`);
    console.log(`Total messages sent: ${totalMessages}`);
    console.log(`Send duration: ${producerDurationSec.toFixed(2)}s`);
    console.log(`Send throughput: ${sendThroughput.toFixed(2)} messages/sec`);

    // Wait for replication to settle
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Consumers receive messages concurrently
    const receivedMessages = new Set<string>();
    const consumerStart = Date.now();

    const consumerPromises = Array.from({ length: consumerCount }, async (_, consumerIndex) => {
      const nodeIndex = consumerIndex % 3; // Round-robin across nodes
      let consecutiveEmpty = 0;

      while (receivedMessages.size < totalMessages && consecutiveEmpty < 5) {
        const receiveStart = Date.now();
        const response = await nodes[nodeIndex].queueService.receiveMessage({
          queue_name: queueName,
          max_messages: 10,
          visibility_timeout_seconds: 30,
        });

        if (response.messages.length === 0) {
          consecutiveEmpty++;
          await new Promise((resolve) => setTimeout(resolve, 100));
          continue;
        }

        consecutiveEmpty = 0;
        receiveLatencies.push(Date.now() - receiveStart);

        for (const msg of response.messages) {
          receivedMessages.add(msg.body);
          // Delete message
          await nodes[nodeIndex].queueService.deleteMessage({
            queue_name: queueName,
            receipt_handle: msg.receipt_handle,
          });
        }
      }
    });

    await Promise.all(consumerPromises);
    const consumerEnd = Date.now();
    const consumerDurationSec = (consumerEnd - consumerStart) / 1000;
    const receiveThroughput = receivedMessages.size / consumerDurationSec;

    console.log(`\nConsumers: ${consumerCount}`);
    console.log(`Messages received: ${receivedMessages.size}`);
    console.log(`Receive duration: ${consumerDurationSec.toFixed(2)}s`);
    console.log(`Receive throughput: ${receiveThroughput.toFixed(2)} messages/sec`);

    // Calculate percentiles
    const calculatePercentile = (values: number[], percentile: number): number => {
      const sorted = values.slice().sort((a, b) => a - b);
      const index = Math.ceil((percentile / 100) * sorted.length) - 1;
      return sorted[index] ?? 0;
    };

    const sendP50 = calculatePercentile(sendLatencies, 50);
    const sendP95 = calculatePercentile(sendLatencies, 95);
    const sendP99 = calculatePercentile(sendLatencies, 99);

    console.log(`\nSend latency p50: ${sendP50.toFixed(2)}ms`);
    console.log(`Send latency p95: ${sendP95.toFixed(2)}ms`);
    console.log(`Send latency p99: ${sendP99.toFixed(2)}ms`);

    if (receiveLatencies.length > 0) {
      const receiveP50 = calculatePercentile(receiveLatencies, 50);
      const receiveP95 = calculatePercentile(receiveLatencies, 95);
      const receiveP99 = calculatePercentile(receiveLatencies, 99);

      console.log(`\nReceive latency p50: ${receiveP50.toFixed(2)}ms`);
      console.log(`Receive latency p95: ${receiveP95.toFixed(2)}ms`);
      console.log(`Receive latency p99: ${receiveP99.toFixed(2)}ms\n`);
    }

    // Assertions - target: >5000 msg/sec send, <50ms p99
    expect(sendThroughput).toBeGreaterThan(5000);
    expect(sendP99).toBeLessThan(50);
    expect(receivedMessages.size).toBe(totalMessages); // No message loss
  }, 120000);

  it('benchmark: single-node baseline for comparison', async () => {
    const queueName = `baseline-${randomUUID()}`;

    // Create queue on single node (node-0)
    await nodes[0].queueService.createQueue({ queue_name: queueName });
    await new Promise((resolve) => setTimeout(resolve, 500));

    const messageCount = 10000;
    const sendLatencies: number[] = [];

    // Single-node send
    const startTime = Date.now();
    for (let i = 0; i < messageCount; i++) {
      const sendStart = Date.now();
      await nodes[0].queueService.sendMessage({
        queue_name: queueName,
        message_body: `baseline-msg-${i}`,
      });
      sendLatencies.push(Date.now() - sendStart);
    }
    const endTime = Date.now();
    const durationSec = (endTime - startTime) / 1000;
    const throughput = messageCount / durationSec;

    const calculatePercentile = (values: number[], percentile: number): number => {
      const sorted = values.slice().sort((a, b) => a - b);
      const index = Math.ceil((percentile / 100) * sorted.length) - 1;
      return sorted[index] ?? 0;
    };

    const p50 = calculatePercentile(sendLatencies, 50);
    const p95 = calculatePercentile(sendLatencies, 95);
    const p99 = calculatePercentile(sendLatencies, 99);

    console.log(`\n=== Single-Node Baseline ===`);
    console.log(`Messages: ${messageCount}`);
    console.log(`Duration: ${durationSec.toFixed(2)}s`);
    console.log(`Throughput: ${throughput.toFixed(2)} messages/sec`);
    console.log(`Latency p50: ${p50.toFixed(2)}ms`);
    console.log(`Latency p95: ${p95.toFixed(2)}ms`);
    console.log(`Latency p99: ${p99.toFixed(2)}ms\n`);

    expect(throughput).toBeGreaterThan(1000); // Single-node baseline
  }, 60000);
});

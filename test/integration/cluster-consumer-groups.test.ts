// Integration test: consumer group rebalance across cluster nodes
// Verifies consumer group coordination and partition rebalancing in a multi-node cluster
//
// TODO(wave3-mq-5): delete with Raft removal
// Bucket: delete-pending-Raft-removal (triaged Wave 2 / MQ-4, 2026-05-14).
// This suite tests cross-node consumer-group coordination, which today is
// brokered by the Raft registry. With MQ's Raft layer removed in Wave 3
// (MQ-5), multi-node consumer-group rebalance will be redesigned (either
// dropped in favor of single-node + sticky routing, or moved into the
// durable backbone). Single-node consumer-group behavior is already
// covered by test/integration/consumer-groups.test.ts (passing).

import { beforeAll, afterAll, describe, it, expect } from '@jest/globals';
import { waitForRaftLeader } from '../helpers/raft-helpers.js';
import { allocatePortRange } from '../helpers/port-allocator.js';
import { QueueService } from '../../src/services/QueueService.js';
import { Cluster } from 'distributed-core';
import { randomUUID } from 'crypto';

describe.skip('consumer group rebalance across cluster nodes', () => {
  const nodes: Array<{ cluster: Cluster; queueService: QueueService; nodeId: string }> = [];
  const basePort = allocatePortRange('cluster-consumer-groups');

  beforeAll(async () => {
    const clusterMembers = ['cg-node-0', 'cg-node-1', 'cg-node-2'];
    // Start 3 nodes
    for (let i = 0; i < 3; i++) {
      const nodeId = `cg-node-${i}`;
      const port = basePort + i;

      const cluster = await Cluster.create({
        nodeId,
        topic: 'message-queue-cg-test',
        transport: {
          type: 'tcp',
          port,
          seedNodes: i === 0 ? [] : [`127.0.0.1:${basePort}`],
        },
        pubsub: {
          type: 'memory',
        },
        registry: {
          type: 'raft',
          raftConfig: {
            dataDir: `/tmp/mq-test-cg-${nodeId}-${Date.now()}`,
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
      if (members.length === 3) {
        break;
      }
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

  it('should create consumer group and join consumers from different nodes', async () => {
    const groupId = `cg-test-${randomUUID()}`;

    // Join consumer from node-0
    await nodes[0].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-0',
      subscriptions: ['topic-a'],
    });

    // Join consumer from node-1
    await nodes[1].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-1',
      subscriptions: ['topic-a'],
    });

    // Wait for group coordination
    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Verify both consumers joined
    const groupInfo = nodes[0].queueService.getConsumerGroupInfo(groupId);
    expect(groupInfo.consumers.length).toBe(2);
    expect(groupInfo.consumers).toContain('consumer-0');
    expect(groupInfo.consumers).toContain('consumer-1');
  });

  it('should distribute partitions across consumers from different nodes', async () => {
    const groupId = `cg-partition-${randomUUID()}`;

    // Join 2 consumers from different nodes
    await nodes[0].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-a',
      subscriptions: ['topic-b'],
    });

    await nodes[1].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-b',
      subscriptions: ['topic-b'],
    });

    // Wait for initial assignment
    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Get assignments
    const groupInfo = nodes[0].queueService.getConsumerGroupInfo(groupId);

    // Verify partitions are assigned
    expect(groupInfo.assignments.length).toBeGreaterThan(0);

    // Verify each consumer got some partitions (in a balanced system)
    const consumer0Partitions = groupInfo.assignments.filter(
      (a) => a.consumer_id === 'consumer-a'
    );
    const consumer1Partitions = groupInfo.assignments.filter(
      (a) => a.consumer_id === 'consumer-b'
    );

    // At least one consumer should have partitions
    expect(consumer0Partitions.length + consumer1Partitions.length).toBeGreaterThan(0);
  });

  it('should trigger rebalance when consumer node is killed', async () => {
    const groupId = `cg-failover-${randomUUID()}`;

    // Join consumers from node-0 and node-1
    await nodes[0].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-x',
      subscriptions: ['topic-c'],
    });

    await nodes[1].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-y',
      subscriptions: ['topic-c'],
    });

    // Wait for initial assignment
    await new Promise((resolve) => setTimeout(resolve, 1000));

    const initialGroupInfo = nodes[0].queueService.getConsumerGroupInfo(groupId);
    const initialConsumerCount = initialGroupInfo.consumers.length;
    expect(initialConsumerCount).toBe(2);

    // Simulate node-1 failure by leaving the consumer group
    await nodes[1].queueService.leaveConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-y',
    });

    // Wait for rebalance
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Verify consumer-y is gone
    const afterGroupInfo = nodes[0].queueService.getConsumerGroupInfo(groupId);
    expect(afterGroupInfo.consumers).not.toContain('consumer-y');
    expect(afterGroupInfo.consumers).toContain('consumer-x');
  });

  it('should reassign orphaned partitions after consumer node dies', async () => {
    const groupId = `cg-orphan-${randomUUID()}`;

    // Join 2 consumers
    await nodes[0].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-p',
      subscriptions: ['topic-d'],
    });

    await nodes[1].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-q',
      subscriptions: ['topic-d'],
    });

    // Wait for initial assignment
    await new Promise((resolve) => setTimeout(resolve, 1000));

    const initialGroupInfo = nodes[0].queueService.getConsumerGroupInfo(groupId);
    const initialPartitionCount = initialGroupInfo.assignments.length;

    // Consumer-q leaves
    await nodes[1].queueService.leaveConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-q',
    });

    // Wait for rebalance
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Verify partitions are still assigned (now all to consumer-p)
    const afterGroupInfo = nodes[0].queueService.getConsumerGroupInfo(groupId);
    const consumerPPartitions = afterGroupInfo.assignments.filter(
      (a) => a.consumer_id === 'consumer-p'
    );

    // Consumer-p should have taken over consumer-q's partitions
    expect(consumerPPartitions.length).toBeGreaterThan(0);

    // No assignments should exist for consumer-q
    const consumerQPartitions = afterGroupInfo.assignments.filter(
      (a) => a.consumer_id === 'consumer-q'
    );
    expect(consumerQPartitions.length).toBe(0);
  });

  it('should preserve offsets across rebalance', async () => {
    const groupId = `cg-offset-${randomUUID()}`;
    const partition = 0;
    const committedOffset = 42;

    // Join consumer and commit an offset
    await nodes[0].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-offset',
      subscriptions: ['topic-e'],
    });

    await nodes[0].queueService.commitConsumerGroupOffset(groupId, partition, committedOffset);

    // Wait for commit to propagate
    await new Promise((resolve) => setTimeout(resolve, 500));

    // Leave and rejoin (simulates rebalance)
    await nodes[0].queueService.leaveConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-offset',
    });

    await new Promise((resolve) => setTimeout(resolve, 500));

    await nodes[1].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-offset-2',
      subscriptions: ['topic-e'],
    });

    // Wait for group to stabilize
    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Fetch offset from different node
    const fetchedOffset = await nodes[1].queueService.fetchConsumerGroupOffset(groupId, partition);
    expect(fetchedOffset).toBe(committedOffset);
  });

  it('should allow new consumer on surviving node to pick up orphaned partitions', async () => {
    const groupId = `cg-pickup-${randomUUID()}`;

    // Join consumer on node-0
    await nodes[0].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-alpha',
      subscriptions: ['topic-f'],
    });

    // Wait for initial assignment
    await new Promise((resolve) => setTimeout(resolve, 1000));

    const initialGroupInfo = nodes[0].queueService.getConsumerGroupInfo(groupId);
    const initialPartitions = initialGroupInfo.assignments.filter(
      (a) => a.consumer_id === 'consumer-alpha'
    );
    expect(initialPartitions.length).toBeGreaterThan(0);

    // Consumer leaves
    await nodes[0].queueService.leaveConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-alpha',
    });

    // Wait for partition release
    await new Promise((resolve) => setTimeout(resolve, 500));

    // New consumer joins on node-2
    await nodes[2].queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-beta',
      subscriptions: ['topic-f'],
    });

    // Wait for rebalance
    await new Promise((resolve) => setTimeout(resolve, 1500));

    // Verify consumer-beta picked up partitions
    const afterGroupInfo = nodes[2].queueService.getConsumerGroupInfo(groupId);
    const betaPartitions = afterGroupInfo.assignments.filter(
      (a) => a.consumer_id === 'consumer-beta'
    );
    expect(betaPartitions.length).toBeGreaterThan(0);
  });
});

// Integration test: 3-node cluster formation and queue replication
// Verifies multi-node cluster discovery, Raft leader election, and cross-node queue visibility
//
// TODO(wave3-mq-5): delete with Raft removal
// Bucket: delete-pending-Raft-removal (triaged Wave 2 / MQ-4, 2026-05-14).
// This suite assumes MQ's Raft layer replicates queue create/send/receive
// across nodes. Per .agent/MQ_RAFT_FUTURE.md / MESSAGE_QUEUE_PLAN.md, MQ's
// Raft layer will be dropped in Wave 3 (MQ-5); cross-node payload visibility
// will be handled by the (eventual) durable backbone, not Raft. Skipping
// here keeps the suite visible-but-intentionally-disabled until removal.

import { beforeAll, afterAll, describe, it, expect } from '@jest/globals';
import { waitForRaftLeader } from '../helpers/raft-helpers.js';
import { allocatePortRange } from '../helpers/port-allocator.js';
import { QueueService } from '../../src/services/QueueService.js';
import { Cluster } from 'distributed-core';
import { loadConfig } from '../../src/config.js';
import { randomUUID } from 'crypto';

describe.skip('3-node cluster formation and queue replication', () => {
  const nodes: Array<{ cluster: Cluster; queueService: QueueService; nodeId: string }> = [];
  const basePort = allocatePortRange('cluster-formation'); // Random port range to avoid conflicts

  beforeAll(async () => {
    const config = loadConfig();
    const clusterMembers = ['test-node-0', 'test-node-1', 'test-node-2'];

    // Spin up 3 message-queue server instances in-process
    for (let i = 0; i < 3; i++) {
      const nodeId = `test-node-${i}`;
      const port = basePort + i;

      // Create cluster node with unique port
      const cluster = await Cluster.create({
        nodeId,
        topic: 'message-queue-test-cluster',
        transport: {
          type: 'tcp',
          port,
          seedNodes: i === 0 ? [] : [`127.0.0.1:${basePort}`], // node-0 is seed, others bootstrap from it
        },
        pubsub: {
          type: 'memory',
        },
        registry: {
          type: 'raft',
          raftConfig: {
            dataDir: `/tmp/mq-test-raft-${nodeId}-${Date.now()}`,
            snapshotThreshold: 1000,
            maxBatchSize: 100,
            preVoteEnabled: true,
            leaseReadEnabled: false,
            maxClockDriftMs: 50,
            staleReadsAllowed: false,
            proposalTimeoutMs: 5000,
            clusterMembers, // All 3 node IDs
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
      queueService.setCluster(cluster);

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
    // Tear down all nodes with robust error handling
    const cleanupPromises = nodes.map(async ({ cluster, queueService }) => {
      try {
        await Promise.race([
          queueService.shutdownAll(1000),
          new Promise((_, reject) => setTimeout(() => reject(new Error('shutdown timeout')), 2000)),
        ]);
      } catch (err) {
        // Ignore shutdown errors
      }

      try {
        await Promise.race([
          cluster.stop(),
          new Promise((_, reject) => setTimeout(() => reject(new Error('stop timeout')), 2000)),
        ]);
      } catch (err) {
        // Ignore stop errors
      }
    });

    await Promise.allSettled(cleanupPromises);
  }, 15000);

  it('should discover all 3 nodes via seed nodes', () => {
    // Verify all 3 nodes see each other in membership
    for (const node of nodes) {
      const members = node.cluster.clusterManager.getAliveMembers();
      expect(members.length).toBe(3);
      const memberIds = members.map((m) => m.id).sort();
      expect(memberIds).toEqual(['test-node-0', 'test-node-1', 'test-node-2']);
    }
  });

  it('should elect a Raft leader', () => {
    // At least one node should be the leader
    const leaders = nodes.filter((node) => {
      try {
        // @ts-expect-error - accessing internal registry for test
        return node.cluster.registry?.raftNode?.isLeader() === true;
      } catch {
        return false;
      }
    });
    expect(leaders.length).toBeGreaterThanOrEqual(1);
  });

  it('should make queue created on node-0 visible from node-1 and node-2', async () => {
    const queueName = `test-queue-${randomUUID()}`;

    // Create queue on node-0
    await nodes[0].queueService.createQueue({
      queue_name: queueName,
    });

    // Wait for replication (up to 2s)
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Verify queue is visible from all nodes
    for (let i = 0; i < nodes.length; i++) {
      const queues = nodes[i].queueService.listQueues();
      expect(queues).toContain(queueName);
    }
  });

  it('should allow sending a message on any node and receiving from any other', async () => {
    const queueName = `test-msg-queue-${randomUUID()}`;
    const messageBody = `Test message ${Date.now()}`;

    // Create queue on node-0
    await nodes[0].queueService.createQueue({
      queue_name: queueName,
    });

    // Wait for replication
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Send message on node-1
    await nodes[1].queueService.sendMessage({
      queue_name: queueName,
      message_body: messageBody,
    });

    // Wait for message replication
    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Receive message from node-2
    const response = await nodes[2].queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 1,
      visibility_timeout_seconds: 30,
    });

    expect(response.messages.length).toBe(1);
    expect(response.messages[0].body).toBe(messageBody);
  });
});

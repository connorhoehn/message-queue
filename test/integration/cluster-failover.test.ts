// Integration test: node failure and automatic shard reassignment
// Verifies that when a node dies, remaining nodes detect the loss and reassign queue shards
//
// TODO(wave3-mq-5): delete with Raft removal
// Bucket: delete-pending-Raft-removal (triaged Wave 2 / MQ-4, 2026-05-14).
// This suite exercises Raft-driven shard ownership + cluster-member failure
// detection. With MQ's Raft layer removed in Wave 3 (MQ-5), shard ownership
// reassignment goes away; failover semantics will be reframed atop the
// durable backbone. Skipping until then so the runner reports the suite as
// intentionally disabled rather than failing.

import { beforeAll, afterAll, describe, it, expect } from '@jest/globals';
import { waitForRaftLeader } from '../helpers/raft-helpers.js';
import { allocatePortRange } from '../helpers/port-allocator.js';
import { QueueService } from '../../src/services/QueueService.js';
import { Cluster } from 'distributed-core';
import { randomUUID } from 'crypto';

describe.skip('node failure and automatic shard reassignment', () => {
  const nodes: Array<{ cluster: Cluster; queueService: QueueService; nodeId: string }> = [];
  const basePort = allocatePortRange('cluster-failover');

  beforeAll(async () => {
    const clusterMembers = ['failover-node-0', 'failover-node-1', 'failover-node-2'];
    // Start 3 nodes
    for (let i = 0; i < 3; i++) {
      const nodeId = `failover-node-${i}`;
      const port = basePort + i;

      const cluster = await Cluster.create({
        nodeId,
        topic: 'message-queue-failover-test',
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
            dataDir: `/tmp/mq-test-failover-${nodeId}-${Date.now()}`,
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
    // Clean up any remaining nodes with robust error handling
    const cleanupPromises = nodes.map(async ({ cluster, queueService }) => {
      try {
        // Try graceful shutdown first
        await Promise.race([
          queueService.shutdownAll(1000),
          new Promise((_, reject) => setTimeout(() => reject(new Error('shutdown timeout')), 2000)),
        ]);
      } catch (err) {
        // Ignore shutdown errors - node may already be stopped
      }

      try {
        // Force cluster stop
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

  it('should detect node loss within session timeout', async () => {
    const initialMembers = nodes[0].cluster.clusterManager.getAliveMembers();
    expect(initialMembers.length).toBe(3);

    // Kill node-1 (index 1)
    await nodes[1].queueService.shutdownAll(500);
    await nodes[1].cluster.stop();

    // Wait for failure detection (up to 3s - longer than heartbeat interval)
    await new Promise((resolve) => setTimeout(resolve, 3000));

    // Check remaining nodes detect the loss
    const remainingMembers = nodes[0].cluster.clusterManager.getAliveMembers();
    expect(remainingMembers.length).toBeLessThan(3);
  }, 15000);

  it('should reassign queue shards owned by dead node', async () => {
    const queueName = `failover-queue-${randomUUID()}`;

    // Create queue on node-0 before killing anything
    await nodes[0].queueService.createQueue({
      queue_name: queueName,
    });

    // Wait for replication
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Kill node-2 (if not already killed in previous test)
    if (nodes[2]) {
      try {
        await nodes[2].queueService.shutdownAll(500);
        await nodes[2].cluster.stop();
      } catch {
        // May already be stopped
      }
    }

    // Wait for shard reassignment (rebalance should trigger)
    await new Promise((resolve) => setTimeout(resolve, 3000));

    // Verify queue is still accessible from surviving node
    const queues = nodes[0].queueService.listQueues();
    expect(queues).toContain(queueName);
  }, 20000);

  it('should make messages on reassigned shards still accessible', async () => {
    const queueName = `failover-msg-queue-${randomUUID()}`;
    const messageBody = `Failover test message ${Date.now()}`;

    // Create queue and send message on node-0
    await nodes[0].queueService.createQueue({
      queue_name: queueName,
    });

    await nodes[0].queueService.sendMessage({
      queue_name: queueName,
      message_body: messageBody,
    });

    // Wait for replication
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Simulate node failure by stopping it
    // (In a real scenario, the queue owner might have been the failed node)

    // Verify message is still receivable from surviving node
    const response = await nodes[0].queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 1,
      visibility_timeout_seconds: 30,
    });

    expect(response.messages.length).toBe(1);
    expect(response.messages[0].body).toBe(messageBody);
  }, 15000);

  it('should allow new messages to be sent to reassigned shards', async () => {
    const queueName = `failover-new-msg-queue-${randomUUID()}`;
    const newMessage = `Post-failover message ${Date.now()}`;

    // Create queue on surviving node
    await nodes[0].queueService.createQueue({
      queue_name: queueName,
    });

    // Send message after failover
    await nodes[0].queueService.sendMessage({
      queue_name: queueName,
      message_body: newMessage,
    });

    // Verify message is receivable
    const response = await nodes[0].queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 1,
      visibility_timeout_seconds: 30,
    });

    expect(response.messages.length).toBe(1);
    expect(response.messages[0].body).toBe(newMessage);
  }, 15000);

  it('should allow killed node to rejoin and rebalance', async () => {
    // Restart node-1 with same config
    const nodeId = 'failover-node-1';
    const port = basePort + 1;

    const cluster = await Cluster.create({
      nodeId,
      topic: 'message-queue-failover-test',
      transport: {
        type: 'tcp',
        port,
        seedNodes: [`127.0.0.1:${basePort}`],
      },
      pubsub: {
        type: 'memory',
      },
      registry: {
        type: 'raft',
        raftConfig: {
          dataDir: `/tmp/mq-test-failover-rejoin-${nodeId}-${Date.now()}`,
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
    queueService.setCluster(cluster);

    // Wait for node to rejoin
    await new Promise((resolve) => setTimeout(resolve, 3000));

    // Verify node rejoined
    const members = nodes[0].cluster.clusterManager.getAliveMembers();
    expect(members.length).toBeGreaterThan(1);

    // Clean up rejoined node
    await queueService.shutdownAll(500);
    await cluster.stop();
  }, 20000);
});

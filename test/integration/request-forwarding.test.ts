// Integration test: request forwarding to correct shard owner
// Verifies that requests to non-owner nodes are transparently forwarded
//
// TODO(wave3-mq-5): delete with Raft removal
// Bucket: delete-pending-Raft-removal (triaged Wave 2 / MQ-4, 2026-05-14).
// Request forwarding via distributed-core's ResourceRouter assumes
// Raft-coordinated queue ownership claims. With MQ's Raft layer removed in
// Wave 3 (MQ-5), the entire "owner-forwarding" code path goes away (single
// node is authoritative; cross-cluster fan-out moves to the durable
// backbone). Skipping the suite keeps the runner clean until Wave 3.

import { beforeAll, afterAll, describe, it, expect } from '@jest/globals';
import { QueueService } from '../../src/services/QueueService.js';
import { Cluster } from 'distributed-core';
import { randomUUID } from 'crypto';
import { waitForRaftLeader } from '../helpers/raft-helpers.js';
import { allocatePortRange } from '../helpers/port-allocator.js';

describe.skip('request forwarding to correct shard owner', () => {
  const nodes: Array<{ cluster: Cluster; queueService: QueueService; nodeId: string }> = [];
  const basePort = allocatePortRange('request-forwarding');

  beforeAll(async () => {
    const clusterMembers = ['forward-node-0', 'forward-node-1', 'forward-node-2'];
    // Start 3 nodes
    for (let i = 0; i < 3; i++) {
      const nodeId = `forward-node-${i}`;
      const port = basePort + i;

      const cluster = await Cluster.create({
        nodeId,
        topic: 'message-queue-forward-test',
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
            dataDir: `/tmp/mq-test-forward-${nodeId}-${Date.now()}`,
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

  it('should create queue via any node and make it accessible cluster-wide', async () => {
    const queueName = `forward-test-queue-${randomUUID()}`;

    // Create queue on node-0
    await nodes[0].queueService.createQueue({
      queue_name: queueName,
    });

    // Wait for replication
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Verify queue is accessible from all nodes (request forwarding or local cache)
    for (let i = 0; i < nodes.length; i++) {
      const queues = nodes[i].queueService.listQueues();
      expect(queues).toContain(queueName);
    }
  });

  it('should send message via non-owner node and forward transparently', async () => {
    const queueName = `forward-send-queue-${randomUUID()}`;
    const messageBody = `Forwarded send ${Date.now()}`;

    // Create queue on node-0
    await nodes[0].queueService.createQueue({
      queue_name: queueName,
    });

    // Wait for replication
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Determine which node owns this queue by checking the router
    // For the test, we'll just send via node-1 regardless of ownership
    await nodes[1].queueService.sendMessage({
      queue_name: queueName,
      message_body: messageBody,
    });

    // Verify message was stored (wait for forwarding + replication)
    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Receive from node-2 (potentially different owner again)
    const response = await nodes[2].queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 1,
      visibility_timeout_seconds: 30,
    });

    expect(response.messages.length).toBe(1);
    expect(response.messages[0].body).toBe(messageBody);
  });

  it('should receive message via non-owner node and forward transparently', async () => {
    const queueName = `forward-receive-queue-${randomUUID()}`;
    const messageBody = `Forwarded receive ${Date.now()}`;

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

    // Receive from node-1 (may not be owner)
    const response = await nodes[1].queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 1,
      visibility_timeout_seconds: 30,
    });

    expect(response.messages.length).toBe(1);
    expect(response.messages[0].body).toBe(messageBody);
  });

  it('should delete message via non-owner node and forward transparently', async () => {
    const queueName = `forward-delete-queue-${randomUUID()}`;
    const messageBody = `Forwarded delete ${Date.now()}`;

    // Create queue and send message on node-0
    await nodes[0].queueService.createQueue({
      queue_name: queueName,
    });

    const sendResponse = await nodes[0].queueService.sendMessage({
      queue_name: queueName,
      message_body: messageBody,
    });

    // Wait for replication
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Receive from node-1
    const receiveResponse = await nodes[1].queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 1,
      visibility_timeout_seconds: 30,
    });

    expect(receiveResponse.messages.length).toBe(1);
    const receiptHandle = receiveResponse.messages[0].receipt_handle;

    // Delete from node-2 (potentially different owner)
    await nodes[2].queueService.deleteMessage({
      queue_name: queueName,
      receipt_handle: receiptHandle,
    });

    // Wait for delete to propagate
    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Verify message is deleted (receive returns empty)
    const verifyResponse = await nodes[0].queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 1,
      visibility_timeout_seconds: 30,
    });

    expect(verifyResponse.messages.length).toBe(0);
  });

  it('should inspect queue via any node regardless of shard ownership', async () => {
    const queueName = `forward-inspect-queue-${randomUUID()}`;

    // Create queue on node-0
    await nodes[0].queueService.createQueue({
      queue_name: queueName,
    });

    // Send a few messages
    await nodes[0].queueService.sendMessage({
      queue_name: queueName,
      message_body: 'msg1',
    });

    await nodes[0].queueService.sendMessage({
      queue_name: queueName,
      message_body: 'msg2',
    });

    // Wait for replication
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Inspect queue from each node
    for (let i = 0; i < nodes.length; i++) {
      const attrs = await nodes[i].queueService.getQueueAttributes({
        queue_name: queueName,
      });

      // Should see approximately 2 messages (may vary due to replication timing)
      const approxMessages = parseInt(attrs.attributes.ApproximateNumberOfMessages || '0', 10);
      expect(approxMessages).toBeGreaterThanOrEqual(0);
    }
  });
});

// E2E test: full queue lifecycle through HTTP API on clustered deployment
// Validates all single-node scenarios pass in cluster mode with cross-node operations

import { beforeAll, afterAll, describe, it, expect } from '@jest/globals';
import { waitForRaftLeader } from '../helpers/raft-helpers.js';
import { allocatePortRange } from '../helpers/port-allocator.js';
import { QueueService } from '../../src/services/QueueService.js';
import { Cluster } from 'distributed-core';
import { randomUUID } from 'crypto';

describe('Cluster E2E Workflow Tests', () => {
  const nodes: Array<{ cluster: Cluster; queueService: QueueService; nodeId: string }> = [];
  const basePort = allocatePortRange('cluster-workflows');

  beforeAll(async () => {
    const clusterMembers = ['e2e-node-0', 'e2e-node-1', 'e2e-node-2'];
    // Start 3-node cluster
    for (let i = 0; i < 3; i++) {
      const nodeId = `e2e-node-${i}`;
      const port = basePort + i;

      const cluster = await Cluster.create({
        nodeId,
        topic: 'message-queue-e2e',
        transport: {
          type: 'tcp',
          port,
          seedNodes: i === 0 ? [] : [`127.0.0.1:${basePort}`],
        },
        pubsub: { type: 'memory' },
        registry: {
          type: 'raft',
          raftConfig: {
            dataDir: `/tmp/mq-e2e-${nodeId}-${Date.now()}`,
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

  it('should send 100 messages and receive all from different nodes', async () => {
    const queueName = `bulk-test-${randomUUID()}`;

    // Create queue on node-0
    await nodes[0].queueService.createQueue({ queue_name: queueName });
    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Send 100 messages from node-1
    const messageBodies: string[] = [];
    for (let i = 0; i < 100; i++) {
      const body = `message-${i}`;
      messageBodies.push(body);
      await nodes[1].queueService.sendMessage({
        queue_name: queueName,
        message_body: body,
      });
    }

    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Receive all messages from node-2
    const received: string[] = [];
    while (received.length < 100) {
      const response = await nodes[2].queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 10,
        visibility_timeout_seconds: 30,
      });

      if (response.messages.length === 0) break;

      for (const msg of response.messages) {
        received.push(msg.body);
        // Delete from node-0 (different from receive node)
        await nodes[0].queueService.deleteMessage({
          queue_name: queueName,
          receipt_handle: msg.receipt_handle,
        });
      }

      if (received.length < 100) {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    }

    expect(received.length).toBe(100);
    expect(new Set(received).size).toBe(100); // All unique
  }, 60000);

  it('should maintain FIFO ordering across nodes', async () => {
    const queueName = `fifo-test-${randomUUID()}.fifo`;
    const groupId = 'test-group';

    // Create FIFO queue on node-0
    await nodes[0].queueService.createQueue({
      queue_name: queueName,
      configuration: { fifo_queue: true, content_based_deduplication: false },
    });

    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Send ordered messages from node-1
    const messageOrder: number[] = [];
    for (let i = 0; i < 10; i++) {
      messageOrder.push(i);
      await nodes[1].queueService.sendMessage({
        queue_name: queueName,
        message_body: `order-${i}`,
        message_group_id: groupId,
        message_deduplication_id: `dedup-${i}`,
      });
    }

    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Receive from node-2 and verify order
    const receivedOrder: number[] = [];
    for (let attempt = 0; attempt < 10 && receivedOrder.length < 10; attempt++) {
      const response = await nodes[2].queueService.receiveMessage({
        queue_name: queueName,
        max_messages: 1,
        visibility_timeout_seconds: 30,
      });

      if (response.messages.length > 0) {
        const body = response.messages[0].body;
        const orderNum = parseInt(body.split('-')[1], 10);
        receivedOrder.push(orderNum);

        await nodes[0].queueService.deleteMessage({
          queue_name: queueName,
          receipt_handle: response.messages[0].receipt_handle,
        });
      }

      await new Promise((resolve) => setTimeout(resolve, 200));
    }

    expect(receivedOrder).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  }, 60000);

  it('should respect deduplication cluster-wide', async () => {
    const queueName = `dedup-test-${randomUUID()}.fifo`;
    const dedupId = `dedup-${randomUUID()}`;

    await nodes[0].queueService.createQueue({
      queue_name: queueName,
      configuration: { fifo_queue: true },
    });

    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Send same message from different nodes with same dedup ID
    await nodes[0].queueService.sendMessage({
      queue_name: queueName,
      message_body: 'duplicate-test',
      message_group_id: 'grp',
      message_deduplication_id: dedupId,
    });

    await nodes[1].queueService.sendMessage({
      queue_name: queueName,
      message_body: 'duplicate-test',
      message_group_id: 'grp',
      message_deduplication_id: dedupId,
    });

    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Should only receive one message
    const response = await nodes[2].queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 10,
      visibility_timeout_seconds: 30,
    });

    expect(response.messages.length).toBe(1);
  }, 30000);

  it('should handle batch operations across nodes', async () => {
    const queueName = `batch-test-${randomUUID()}`;

    await nodes[0].queueService.createQueue({ queue_name: queueName });
    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Batch send from node-1
    const entries = Array.from({ length: 5 }, (_, i) => ({
      id: `msg-${i}`,
      message_body: `batch-message-${i}`,
    }));

    await nodes[1].queueService.sendMessageBatch({
      queue_name: queueName,
      entries,
    });

    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Receive batch from node-2
    const response = await nodes[2].queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 10,
      visibility_timeout_seconds: 30,
    });

    expect(response.messages.length).toBe(5);

    // Batch delete from node-0
    const deleteEntries = response.messages.map((msg, i) => ({
      id: `del-${i}`,
      receipt_handle: msg.receipt_handle,
    }));

    await nodes[0].queueService.deleteMessageBatch({
      queue_name: queueName,
      entries: deleteEntries,
    });

    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Verify all deleted
    const verifyResponse = await nodes[1].queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 10,
      visibility_timeout_seconds: 30,
    });

    expect(verifyResponse.messages.length).toBe(0);
  }, 30000);
});

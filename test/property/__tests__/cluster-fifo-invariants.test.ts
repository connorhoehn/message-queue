// Property-based tests for FIFO ordering invariants across cluster nodes
// Uses fast-check to generate random sequences of send/receive operations across multiple nodes

import * as fc from 'fast-check';
import { QueueService } from '../../../src/services/QueueService.js';
import { Cluster } from 'distributed-core';

describe('FIFO ordering invariants in clustered mode (property-based)', () => {
  let nodes: Array<{ cluster: Cluster; queueService: QueueService; nodeId: string }> = [];
  const basePort = allocatePortRange('cluster-fifo-invariants');

  // Helper function to wait for queue ownership to replicate across cluster
  async function waitForQueueOwnership(queueName: string, timeoutMs = 5000): Promise<void> {
    const startTime = Date.now();
    while (Date.now() - startTime < timeoutMs) {
      let allNodesAware = true;
      for (const node of nodes) {
        try {
          const route = node.cluster.router.route(queueName);
          if (!route) {
            allNodesAware = false;
            break;
          }
        } catch {
          allNodesAware = false;
          break;
        }
      }
      if (allNodesAware) {
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    throw new Error(`Queue ownership for ${queueName} did not replicate within ${timeoutMs}ms`);
  }

  beforeAll(async () => {
    const clusterMembers = ['prop-cluster-node-0', 'prop-cluster-node-1', 'prop-cluster-node-2'];
    // Start 3-node cluster
    for (let i = 0; i < 3; i++) {
      const nodeId = `prop-cluster-node-${i}`;
      const port = basePort + i;

      const cluster = await Cluster.create({
        nodeId,
        topic: 'message-queue-prop-cluster',
        transport: {
          type: 'tcp',
          port,
          seedNodes: i === 0 ? [] : [`127.0.0.1:${basePort}`],
        },
        pubsub: { type: 'memory' },
        registry: {
          type: 'raft',
          raftConfig: {
            dataDir: `/tmp/mq-prop-cluster-${nodeId}-${Date.now()}`,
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

    // Wait for cluster formation and leader election
    const startTime = Date.now();
    while (Date.now() - startTime < 10000) {
      const members = nodes[0].cluster.clusterManager.getAliveMembers();
      if (members.length === 3) {
        // Check if Raft has elected a leader
        const hasLeader = nodes.some((node) => {
          try {
            // @ts-expect-error - accessing internal registry for test
            return node.cluster.registry?.raftNode?.isLeader() === true;
          } catch {
            return false;
          }
        });
        if (hasLeader) {
          break;
        }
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

  test('FIFO ordering maintained within message group across nodes', async () => {
    // Wait for leader to be stable before test runs
    const waitStart = Date.now();
    while (Date.now() - waitStart < 5000) {
      const hasLeader = nodes.some((node) => {
        try {
          // @ts-expect-error - accessing internal registry for test
          return node.cluster.registry?.raftNode?.isLeader() === true;
        } catch {
          return false;
        }
      });
      if (hasLeader) break;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }

    await fc.assert(
      fc.asyncProperty(
        fc.string({ minLength: 1, maxLength: 20 }), // group ID
        fc.integer({ min: 5, max: 15 }), // message count
        fc.array(fc.integer({ min: 0, max: 2 }), { minLength: 5, maxLength: 15 }), // node indices for sends
        async (groupId, messageCount, sendNodeIndices) => {
          const queueName = `fifo-cluster-${Date.now()}-${Math.random()}.fifo`;

          // Create queue on node-0
          await nodes[0].queueService.createQueue({
            queue_name: queueName,
            configuration: {
              fifo_queue: true,
              content_based_deduplication: false,
            },
          });

          await waitForQueueOwnership(queueName);

          // Send messages from different nodes (round-robin or random)
          const sentMessages: string[] = [];
          for (let i = 0; i < messageCount; i++) {
            const body = `msg-${i}`;
            const nodeIndex = sendNodeIndices[i % sendNodeIndices.length];
            sentMessages.push(body);

            await nodes[nodeIndex].queueService.sendMessage({
              queue_name: queueName,
              message_body: body,
              message_group_id: groupId,
              message_deduplication_id: `${groupId}-${i}`,
            });
          }

          // Wait for replication
          await new Promise((resolve) => setTimeout(resolve, 1000));

          // Receive messages from different nodes
          const receivedMessages: string[] = [];
          let consecutiveEmpty = 0;

          while (receivedMessages.length < messageCount && consecutiveEmpty < 3) {
            const nodeIndex = receivedMessages.length % 3;
            const response = await nodes[nodeIndex].queueService.receiveMessage({
              queue_name: queueName,
              max_messages: 1,
              visibility_timeout_seconds: 30,
            });

            if (response.messages.length > 0) {
              receivedMessages.push(response.messages[0].body);
              consecutiveEmpty = 0;
              await nodes[nodeIndex].queueService.deleteMessage({
                queue_name: queueName,
                receipt_handle: response.messages[0].receipt_handle,
              });
            } else {
              consecutiveEmpty++;
              await new Promise((resolve) => setTimeout(resolve, 100));
            }
          }

          // Invariant: FIFO ordering preserved
          expect(receivedMessages).toEqual(sentMessages);

          // Cleanup
          await nodes[0].queueService.deleteQueue({ queue_name: queueName });
        }
      ),
      { numRuns: 10 } // Run 10 property test iterations
    );
  }, 120000);

  test('Deduplication IDs respected cluster-wide', async () => {
    // Wait for leader to be stable before test runs
    const waitStart = Date.now();
    while (Date.now() - waitStart < 5000) {
      const hasLeader = nodes.some((node) => {
        try {
          // @ts-expect-error - accessing internal registry for test
          return node.cluster.registry?.raftNode?.isLeader() === true;
        } catch {
          return false;
        }
      });
      if (hasLeader) break;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }

    await fc.assert(
      fc.asyncProperty(
        fc.string({ minLength: 1, maxLength: 20 }), // group ID
        fc.string({ minLength: 1, maxLength: 20 }), // dedup ID
        fc.integer({ min: 2, max: 5 }), // duplicate send count
        async (groupId, dedupId, duplicateCount) => {
          const queueName = `dedup-cluster-${Date.now()}-${Math.random()}.fifo`;

          await nodes[0].queueService.createQueue({
            queue_name: queueName,
            configuration: {
              fifo_queue: true,
              content_based_deduplication: false,
            },
          });

          await waitForQueueOwnership(queueName);

          // Send same message multiple times from different nodes with same dedup ID
          for (let i = 0; i < duplicateCount; i++) {
            const nodeIndex = i % 3;
            await nodes[nodeIndex].queueService.sendMessage({
              queue_name: queueName,
              message_body: 'duplicate-message',
              message_group_id: groupId,
              message_deduplication_id: dedupId,
            });
          }

          await new Promise((resolve) => setTimeout(resolve, 1000));

          // Receive messages from any node
          const receivedMessages: string[] = [];
          for (let attempt = 0; attempt < 10; attempt++) {
            const nodeIndex = attempt % 3;
            const response = await nodes[nodeIndex].queueService.receiveMessage({
              queue_name: queueName,
              max_messages: 10,
              visibility_timeout_seconds: 30,
            });

            if (response.messages.length === 0) break;

            receivedMessages.push(...response.messages.map((m) => m.body));
            for (const msg of response.messages) {
              await nodes[nodeIndex].queueService.deleteMessage({
                queue_name: queueName,
                receipt_handle: msg.receipt_handle,
              });
            }
          }

          // Invariant: only one message received despite multiple sends
          expect(receivedMessages.length).toBe(1);
          expect(receivedMessages[0]).toBe('duplicate-message');

          await nodes[0].queueService.deleteQueue({ queue_name: queueName });
        }
      ),
      { numRuns: 10 }
    );
  }, 120000);

  test('Visibility timeout globally consistent across nodes', async () => {
    // Wait for leader to be stable before test runs
    const waitStart = Date.now();
    while (Date.now() - waitStart < 5000) {
      const hasLeader = nodes.some((node) => {
        try {
          // @ts-expect-error - accessing internal registry for test
          return node.cluster.registry?.raftNode?.isLeader() === true;
        } catch {
          return false;
        }
      });
      if (hasLeader) break;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }

    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 1, max: 5 }), // visibility timeout in seconds
        fc.integer({ min: 2, max: 8 }), // message count
        async (visibilityTimeoutSec, messageCount) => {
          const queueName = `visibility-${Date.now()}-${Math.random()}.fifo`;

          await nodes[0].queueService.createQueue({
            queue_name: queueName,
            configuration: {
              fifo_queue: true,
              content_based_deduplication: false,
            },
          });

          await waitForQueueOwnership(queueName);

          // Send messages from node-0
          for (let i = 0; i < messageCount; i++) {
            await nodes[0].queueService.sendMessage({
              queue_name: queueName,
              message_body: `vis-msg-${i}`,
              message_group_id: 'test-group',
              message_deduplication_id: `vis-${i}`,
            });
          }

          await new Promise((resolve) => setTimeout(resolve, 1000));

          // Receive from node-1 with visibility timeout
          const response1 = await nodes[1].queueService.receiveMessage({
            queue_name: queueName,
            max_messages: messageCount,
            visibility_timeout_seconds: visibilityTimeoutSec,
          });

          const receivedCount1 = response1.messages.length;
          expect(receivedCount1).toBeGreaterThan(0);

          // Immediately try to receive from node-2 (should get nothing - visibility timeout)
          const response2 = await nodes[2].queueService.receiveMessage({
            queue_name: queueName,
            max_messages: 10,
            visibility_timeout_seconds: 30,
          });

          // Invariant: visibility timeout prevents immediate re-receipt
          expect(response2.messages.length).toBe(0);

          // Wait for visibility timeout to expire
          await new Promise((resolve) => setTimeout(resolve, visibilityTimeoutSec * 1000 + 500));

          // Now should be able to receive from node-2
          const response3 = await nodes[2].queueService.receiveMessage({
            queue_name: queueName,
            max_messages: 10,
            visibility_timeout_seconds: 30,
          });

          // Invariant: messages become available after timeout
          expect(response3.messages.length).toBe(receivedCount1);

          // Cleanup
          for (const msg of response3.messages) {
            await nodes[2].queueService.deleteMessage({
              queue_name: queueName,
              receipt_handle: msg.receipt_handle,
            });
          }

          await nodes[0].queueService.deleteQueue({ queue_name: queueName });
        }
      ),
      { numRuns: 5 } // Fewer runs due to timeout waits
    );
  }, 180000);
});

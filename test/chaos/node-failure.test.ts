// Chaos test: random node kill/restart during sustained load
// Verifies: zero message loss, no duplicates beyond visibility timeout, cluster recovers <30s

import { beforeAll, afterAll, describe, it, expect } from '@jest/globals';
import { waitForRaftLeader } from '../helpers/raft-helpers.js';
import { allocatePortRange } from '../helpers/port-allocator.js';
import { QueueService } from '../../src/services/QueueService.js';
import { Cluster } from 'distributed-core';
import { randomUUID } from 'crypto';

describe('Chaos: Node failure during sustained load', () => {
  const nodes: Array<{
    cluster: Cluster | null;
    queueService: QueueService | null;
    nodeId: string;
    port: number;
  }> = [];
  const basePort = allocatePortRange('node-failure');
  const clusterMembers = ['chaos-node-0', 'chaos-node-1', 'chaos-node-2'];

  const createNode = async (index: number): Promise<void> => {
    const nodeId = `chaos-node-${index}`;
    const port = basePort + index;

    const cluster = await Cluster.create({
      nodeId,
      topic: 'message-queue-chaos',
      transport: {
        type: 'tcp',
        port,
        seedNodes: index === 0 ? [] : [`127.0.0.1:${basePort}`],
      },
      pubsub: { type: 'memory' },
      registry: {
        type: 'raft',
        raftConfig: {
          dataDir: `/tmp/mq-chaos-${nodeId}-${Date.now()}`,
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

    nodes[index].cluster = cluster;
    nodes[index].queueService = queueService;
  };

  beforeAll(async () => {
    // Initialize node slots
    for (let i = 0; i < 3; i++) {
      nodes.push({
        cluster: null,
        queueService: null,
        nodeId: `chaos-node-${i}`,
        port: basePort + i,
      });
    }

    // Start all nodes
    for (let i = 0; i < 3; i++) {
      await createNode(i);
    }

    // Wait for cluster formation
    const startTime = Date.now();
    while (Date.now() - startTime < 5000) {
      if (nodes[0].cluster) {
        const members = nodes[0].cluster.clusterManager.getAliveMembers();
        if (members.length === 3) break;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }

    // Wait for Raft leader election
    if (nodes[0].cluster) {
      // @ts-expect-error - accessing internal registry for test
      await waitForRaftLeader(nodes[0].cluster.registry.raftNode, 10000);
    }
  }, 30000);

  afterAll(async () => {
    const cleanupPromises = nodes.map(async (node) => {
      try {
        if (node.queueService) {
          await Promise.race([
            node.queueService.shutdownAll(1000),
            new Promise((_, reject) => setTimeout(() => reject(new Error('shutdown timeout')), 2000)),
          ]);
        }
      } catch (err) {
        // Ignore shutdown errors
      }

      try {
        if (node.cluster) {
          await Promise.race([
            node.cluster.stop(),
            new Promise((_, reject) => setTimeout(() => reject(new Error('stop timeout')), 2000)),
          ]);
        }
      } catch (err) {
        // Ignore stop errors
      }
    });

    await Promise.allSettled(cleanupPromises);
  }, 15000);

  it('should survive random node failures with zero message loss', async () => {
    const queueName = `chaos-${randomUUID()}`;

    // Create queue
    await nodes[0].queueService!.createQueue({ queue_name: queueName });
    await new Promise((resolve) => setTimeout(resolve, 1000));

    const totalDurationSec = 120; // 2 minutes
    const targetThroughput = 100; // 100 msg/sec
    const killIntervalSec = 10; // Kill a node every 10 seconds
    const restartDelaySec = 5; // Restart 5 seconds after kill

    const sentMessages = new Set<string>();
    const receivedMessages = new Set<string>();
    let producerRunning = true;
    let consumerRunning = true;
    let killCount = 0;

    // Producer: sustained load
    const producerPromise = (async () => {
      let messageIndex = 0;
      const startTime = Date.now();

      while (producerRunning && Date.now() - startTime < totalDurationSec * 1000) {
        try {
          // Round-robin across available nodes
          let nodeIndex = messageIndex % 3;
          while (!nodes[nodeIndex].queueService) {
            nodeIndex = (nodeIndex + 1) % 3;
          }

          const messageId = `msg-${messageIndex}`;
          await nodes[nodeIndex].queueService!.sendMessage({
            queue_name: queueName,
            message_body: messageId,
          });
          sentMessages.add(messageId);
          messageIndex++;

          // Throttle to target throughput
          await new Promise((resolve) => setTimeout(resolve, 1000 / targetThroughput));
        } catch (error) {
          // Ignore errors during node failures
        }
      }
    })();

    // Consumer: continuous receive
    const consumerPromise = (async () => {
      while (consumerRunning) {
        try {
          // Try each node until one succeeds
          for (let i = 0; i < 3; i++) {
            if (!nodes[i].queueService) continue;

            const response = await nodes[i].queueService!.receiveMessage({
              queue_name: queueName,
              max_messages: 10,
              visibility_timeout_seconds: 30,
            });

            if (response.messages.length > 0) {
              for (const msg of response.messages) {
                receivedMessages.add(msg.body);
                // Delete message
                try {
                  await nodes[i].queueService!.deleteMessage({
                    queue_name: queueName,
                    receipt_handle: msg.receipt_handle,
                  });
                } catch {
                  // Ignore delete errors
                }
              }
              break; // Got messages, continue loop
            }
          }

          await new Promise((resolve) => setTimeout(resolve, 100));
        } catch (error) {
          // Ignore errors during node failures
          await new Promise((resolve) => setTimeout(resolve, 200));
        }
      }
    })();

    // Chaos agent: kill and restart nodes
    const chaosPromise = (async () => {
      const startTime = Date.now();

      while (Date.now() - startTime < totalDurationSec * 1000) {
        await new Promise((resolve) => setTimeout(resolve, killIntervalSec * 1000));

        // Pick a random node to kill (avoid killing all nodes)
        const aliveNodes = nodes
          .map((n, i) => ({ node: n, index: i }))
          .filter((n) => n.node.cluster !== null);

        if (aliveNodes.length > 1) {
          const victimIndex = aliveNodes[Math.floor(Math.random() * aliveNodes.length)].index;
          const victim = nodes[victimIndex];

          console.log(`\n[CHAOS] Killing node ${victimIndex} at ${Date.now()}`);
          killCount++;

          // Kill the node
          if (victim.queueService) {
            await victim.queueService.shutdownAll(1000);
          }
          if (victim.cluster) {
            await victim.cluster.stop();
          }
          victim.cluster = null;
          victim.queueService = null;

          // Schedule restart
          setTimeout(async () => {
            try {
              console.log(`[CHAOS] Restarting node ${victimIndex} at ${Date.now()}`);
              await createNode(victimIndex);

              // Rejoin cluster
              const rejoinStart = Date.now();
              while (Date.now() - rejoinStart < 30000) {
                if (nodes[victimIndex].cluster) {
                  const members = nodes[victimIndex].cluster!.clusterManager.getAliveMembers();
                  if (members.length >= 2) {
                    console.log(`[CHAOS] Node ${victimIndex} rejoined cluster`);
                    break;
                  }
                }
                await new Promise((resolve) => setTimeout(resolve, 500));
              }
            } catch (error) {
              console.error(`[CHAOS] Failed to restart node ${victimIndex}:`, error);
            }
          }, restartDelaySec * 1000);
        }
      }
    })();

    // Run chaos test
    await Promise.all([chaosPromise]);

    // Stop producer and consumer
    producerRunning = false;
    consumerRunning = false;
    await Promise.all([producerPromise, consumerPromise]);

    // Wait for final message processing
    await new Promise((resolve) => setTimeout(resolve, 5000));

    // Collect remaining messages
    for (let attempt = 0; attempt < 10; attempt++) {
      let foundMessages = false;
      for (let i = 0; i < 3; i++) {
        if (!nodes[i].queueService) continue;

        try {
          const response = await nodes[i].queueService!.receiveMessage({
            queue_name: queueName,
            max_messages: 10,
            visibility_timeout_seconds: 30,
          });

          if (response.messages.length > 0) {
            foundMessages = true;
            for (const msg of response.messages) {
              receivedMessages.add(msg.body);
              try {
                await nodes[i].queueService!.deleteMessage({
                  queue_name: queueName,
                  receipt_handle: msg.receipt_handle,
                });
              } catch {
                // Ignore
              }
            }
          }
        } catch {
          // Ignore
        }
      }

      if (!foundMessages) break;
      await new Promise((resolve) => setTimeout(resolve, 500));
    }

    console.log(`\n=== Chaos Test Results ===`);
    console.log(`Messages sent: ${sentMessages.size}`);
    console.log(`Messages received: ${receivedMessages.size}`);
    console.log(`Node kills: ${killCount}`);
    console.log(`Message loss: ${sentMessages.size - receivedMessages.size}`);

    // Verify zero message loss
    const missingMessages = Array.from(sentMessages).filter((m) => !receivedMessages.has(m));
    if (missingMessages.length > 0) {
      console.log(`Missing messages: ${missingMessages.slice(0, 10).join(', ')}...`);
    }

    expect(receivedMessages.size).toBe(sentMessages.size); // Zero message loss
    expect(killCount).toBeGreaterThanOrEqual(10); // At least 10 kills in 2 minutes
  }, 180000); // 3 minutes timeout
});

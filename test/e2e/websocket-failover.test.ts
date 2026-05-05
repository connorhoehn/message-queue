// E2E test: WebSocket subscriptions survive node failover
// Verifies that WebSocket clients can reconnect and resume subscriptions after node failure

import { beforeAll, afterAll, describe, it, expect } from '@jest/globals';
import { waitForRaftLeader } from '../helpers/raft-helpers.js';
import { QueueService } from '../../src/services/QueueService.js';
import { Cluster } from 'distributed-core';
import { randomUUID } from 'crypto';
import WebSocket from 'ws';

describe('WebSocket subscriptions survive node failover', () => {
  const nodes: Array<{ cluster: Cluster; queueService: QueueService; nodeId: string; wsPort: number }> = [];
  const baseClusterPort = 24000 + Math.floor(Math.random() * 1000);
  const baseWsPort = 25000 + Math.floor(Math.random() * 1000);

  beforeAll(async () => {
    const clusterMembers = ['ws-failover-node-0', 'ws-failover-node-1', 'ws-failover-node-2'];
    // Start 3-node cluster
    for (let i = 0; i < 3; i++) {
      const nodeId = `ws-failover-node-${i}`;
      const clusterPort = baseClusterPort + i;
      const wsPort = baseWsPort + i;

      const cluster = await Cluster.create({
        nodeId,
        topic: 'message-queue-ws-failover',
        transport: {
          type: 'tcp',
          port: clusterPort,
          seedNodes: i === 0 ? [] : [`127.0.0.1:${baseClusterPort}`],
        },
        pubsub: { type: 'memory' },
        registry: {
          type: 'raft',
          raftConfig: {
            dataDir: `/tmp/mq-ws-failover-${nodeId}-${Date.now()}`,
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

      nodes.push({ cluster, queueService, nodeId, wsPort });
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
    await Promise.all(
      nodes.map(async ({ cluster, queueService }) => {
        await queueService.shutdownAll(1000);
        await cluster.stop();
      })
    );
  }, 15000);

  it('should reconnect WebSocket after node-0 failure and resume subscription', async () => {
    const queueName = `ws-failover-${randomUUID()}`;

    // Create queue on node-0
    await nodes[0].queueService.createQueue({ queue_name: queueName });
    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Track received messages
    const receivedMessages: string[] = [];
    let ws: WebSocket | null = null;
    let currentNodeIndex = 0;

    // Connect to node-0 and subscribe
    const connectAndSubscribe = (nodeIndex: number): Promise<void> => {
      return new Promise((resolve, reject) => {
        const wsUrl = `ws://localhost:${nodes[nodeIndex].wsPort}`;
        ws = new WebSocket(wsUrl);

        ws.on('open', () => {
          // Subscribe to queue
          ws!.send(JSON.stringify({
            type: 'subscribe',
            queue_name: queueName,
          }));
        });

        ws.on('message', (data) => {
          try {
            const message = JSON.parse(data.toString());
            if (message.type === 'subscribed') {
              currentNodeIndex = nodeIndex;
              resolve();
            } else if (message.type === 'message') {
              receivedMessages.push(message.body);
              // Acknowledge message
              ws!.send(JSON.stringify({
                type: 'ack',
                receipt_handle: message.receipt_handle,
              }));
            }
          } catch (error) {
            // Ignore parse errors
          }
        });

        ws.on('error', (error) => {
          reject(error);
        });

        // Set timeout for connection
        setTimeout(() => {
          if (ws!.readyState !== WebSocket.OPEN) {
            reject(new Error('WebSocket connection timeout'));
          }
        }, 5000);
      });
    };

    // Initial connection to node-0
    await connectAndSubscribe(0);
    expect(currentNodeIndex).toBe(0);

    // Send 5 messages before failover
    for (let i = 0; i < 5; i++) {
      await nodes[1].queueService.sendMessage({
        queue_name: queueName,
        message_body: `pre-failover-${i}`,
      });
    }

    await new Promise((resolve) => setTimeout(resolve, 1000));

    // Verify messages received
    expect(receivedMessages.length).toBeGreaterThanOrEqual(5);
    const preFailoverReceived = receivedMessages.filter(m => m.startsWith('pre-failover')).length;
    expect(preFailoverReceived).toBe(5);

    // Kill node-0 (simulate crash)
    if (ws) {
      ws.close();
    }
    await nodes[0].cluster.stop();
    await nodes[0].queueService.shutdownAll(1000);

    // Wait for failure detection
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Send messages during failover window
    for (let i = 0; i < 3; i++) {
      await nodes[1].queueService.sendMessage({
        queue_name: queueName,
        message_body: `during-failover-${i}`,
      });
    }

    // Client reconnects to node-1
    await connectAndSubscribe(1);
    expect(currentNodeIndex).toBe(1);

    // Send more messages after reconnection
    for (let i = 0; i < 5; i++) {
      await nodes[2].queueService.sendMessage({
        queue_name: queueName,
        message_body: `post-failover-${i}`,
      });
    }

    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Verify all messages received (including failover window messages)
    const duringFailoverReceived = receivedMessages.filter(m => m.startsWith('during-failover')).length;
    const postFailoverReceived = receivedMessages.filter(m => m.startsWith('post-failover')).length;

    expect(duringFailoverReceived).toBe(3); // Messages sent during failover should be received
    expect(postFailoverReceived).toBe(5); // Messages after reconnection should be received

    // Cleanup
    if (ws) {
      ws.close();
    }
  }, 60000);

  it('should handle subscription re-establishment with correct ack tracking', async () => {
    const queueName = `ws-ack-${randomUUID()}`;

    await nodes[1].queueService.createQueue({ queue_name: queueName });
    await new Promise((resolve) => setTimeout(resolve, 1000));

    let ws: WebSocket | null = null;
    const ackedMessages: string[] = [];

    const connectToNode = async (nodeIndex: number): Promise<void> => {
      return new Promise((resolve, reject) => {
        const wsUrl = `ws://localhost:${nodes[nodeIndex].wsPort}`;
        ws = new WebSocket(wsUrl);

        ws.on('open', () => {
          ws!.send(JSON.stringify({
            type: 'subscribe',
            queue_name: queueName,
          }));
        });

        ws.on('message', (data) => {
          const message = JSON.parse(data.toString());
          if (message.type === 'subscribed') {
            resolve();
          } else if (message.type === 'message') {
            ackedMessages.push(message.body);
            // Acknowledge immediately
            ws!.send(JSON.stringify({
              type: 'ack',
              receipt_handle: message.receipt_handle,
            }));
          }
        });

        ws.on('error', reject);

        setTimeout(() => {
          if (ws!.readyState !== WebSocket.OPEN) {
            reject(new Error('Connection timeout'));
          }
        }, 5000);
      });
    };

    // Connect to node-1
    await connectToNode(1);

    // Send messages
    for (let i = 0; i < 3; i++) {
      await nodes[2].queueService.sendMessage({
        queue_name: queueName,
        message_body: `ack-test-${i}`,
      });
    }

    await new Promise((resolve) => setTimeout(resolve, 1000));
    expect(ackedMessages.length).toBe(3);

    // Disconnect and reconnect to node-2
    if (ws) {
      ws.close();
    }

    await new Promise((resolve) => setTimeout(resolve, 500));
    await connectToNode(2);

    // Send more messages
    for (let i = 3; i < 6; i++) {
      await nodes[1].queueService.sendMessage({
        queue_name: queueName,
        message_body: `ack-test-${i}`,
      });
    }

    await new Promise((resolve) => setTimeout(resolve), 1000);

    // All messages should be acked exactly once
    expect(ackedMessages.length).toBe(6);
    expect(new Set(ackedMessages).size).toBe(6); // No duplicates

    if (ws) {
      ws.close();
    }
  }, 30000);
});

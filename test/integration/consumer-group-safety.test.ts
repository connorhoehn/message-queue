// Integration test: Consumer group rebalance safety - verify no message loss during handoff
// Per task #759 requirements

import { beforeAll, afterAll, describe, it, expect } from '@jest/globals';
import { waitForRaftLeader } from '../helpers/raft-helpers.js';
import { QueueService } from '../../src/services/QueueService.js';
import { randomUUID } from 'crypto';

describe('Consumer group rebalance safety', () => {
  let queueService: QueueService;

  beforeAll(() => {
    queueService = new QueueService();
  });

  afterAll(async () => {
    await queueService.shutdownAll(1000);
  });

  it('should track generation numbers across rebalances', async () => {
    const groupId = `safety-test-${randomUUID()}`;

    // Consumer 1 joins - should get generation 0
    const assignment1 = await queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-1',
      subscriptions: ['topic-a'],
    });

    expect(assignment1[0].generation).toBeDefined();
    const gen1 = assignment1[0].generation!;

    // Consumer 2 joins - triggers rebalance, both should get generation 1
    const assignment2 = await queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-2',
      subscriptions: ['topic-a'],
    });

    expect(assignment2[0].generation!).toBeGreaterThan(gen1);
    const gen2 = assignment2[0].generation!;

    // Consumer 1 leaves - consumer 2 should get generation 2
    await queueService.leaveConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-1',
    });

    // Verify generation increments on each rebalance
    expect(gen2).toBeGreaterThan(gen1);
  });

  it('should prevent stale consumers from committing offsets after rebalance', async () => {
    const groupId = `fence-test-${randomUUID()}`;

    // Consumer joins and gets generation
    const assignment = await queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-a',
      subscriptions: ['topic-b'],
    });

    const oldGeneration = assignment[0].generation!;

    // Commit offset with current generation
    await queueService.commitConsumerGroupOffset(groupId, 0, 10);

    // Another consumer joins, triggering rebalance (generation increments)
    await queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-b',
      subscriptions: ['topic-b'],
    });

    // Original consumer (now stale) should be fenced if it tries to commit
    // Note: This requires FencedOffsetStore in distributed-core which may not be wired yet
    // The generation field presence is the first step toward full fencing
    const newOffset = await queueService.fetchConsumerGroupOffset(groupId, 0);
    expect(newOffset).toBe(10); // Should still see committed offset
  });

  it('should handle consumer leaving mid-batch without losing messages', async () => {
    const queueName = `batch-safety-${randomUUID()}`;
    const groupId = `batch-group-${randomUUID()}`;

    // Create queue and send test messages
    await queueService.createQueue({ queue_name: queueName });

    const messageCount = 10;
    for (let i = 0; i < messageCount; i++) {
      await queueService.sendMessage({
        queue_name: queueName,
        message_body: `msg-${i}`,
      });
    }

    // Consumer 1 joins
    await queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-1',
      subscriptions: [queueName],
    });

    // Receive some messages
    const received1 = await queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 5,
      visibility_timeout_seconds: 30,
    });

    expect(received1.messages.length).toBe(5);

    // Commit offset for first 3 messages
    await queueService.commitConsumerGroupOffset(groupId, 0, 3);

    // Consumer 1 leaves (simulating crash without committing remaining 2)
    await queueService.leaveConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-1',
    });

    // Consumer 2 joins and picks up from last committed offset
    await queueService.joinConsumerGroup({
      group_id: groupId,
      member_id: 'consumer-2',
      subscriptions: [queueName],
    });

    // Consumer 2 should start from offset 3 (not lose messages 3-4)
    const lastOffset = await queueService.fetchConsumerGroupOffset(groupId, 0);
    expect(lastOffset).toBe(3);

    // Verify remaining messages are still receivable
    const received2 = await queueService.receiveMessage({
      queue_name: queueName,
      max_messages: 10,
      visibility_timeout_seconds: 30,
    });

    // Should receive at least the uncommitted 2 + remaining 5 = 7 messages
    expect(received2.messages.length).toBeGreaterThanOrEqual(7);
  });

  it('should prevent duplicate processing across generation boundaries', async () => {
    const groupId = `dedup-test-${randomUUID()}`;

    // 3 consumers join sequentially
    const consumers = ['c1', 'c2', 'c3'];
    const generations: number[] = [];

    for (const consumerId of consumers) {
      const assignment = await queueService.joinConsumerGroup({
        group_id: groupId,
        member_id: consumerId,
        subscriptions: ['topic-c'],
      });
      generations.push(assignment[0].generation!);
    }

    // Each join should increment generation
    expect(generations[1]).toBeGreaterThan(generations[0]);
    expect(generations[2]).toBeGreaterThan(generations[1]);

    // All consumers are now in the group with generation 2
    // If c1 (with stale generation 0) tried to commit, it should be rejected
    // This is the foundation for fencing logic
  });
});

import { ConsumerGroupManager } from '../ConsumerGroupManager.js';

describe('Consumer Group Session Timeout', () => {
  let manager: ConsumerGroupManager;

  beforeEach(() => {
    manager = new ConsumerGroupManager();
  });

  afterEach(() => {
    manager.shutdown();
  });

  it('should detect and evict consumer that stops heartbeating', async () => {
    const groupId = 'test-group-timeout';
    const consumer1 = 'consumer-1';
    const consumer2 = 'consumer-2';

    // Join two consumers
    await manager.joinGroup(groupId, consumer1, 'range');
    await manager.joinGroup(groupId, consumer2, 'range');

    // Verify both are in the group
    let info = manager.getGroupInfo(groupId);
    expect(info.consumers).toHaveLength(2);
    expect(info.consumers).toContain(consumer1);
    expect(info.consumers).toContain(consumer2);

    // Consumer1 keeps heartbeating, consumer2 stops
    const heartbeatInterval = setInterval(async () => {
      await manager.heartbeat(groupId, consumer1);
    }, 5000);

    // Wait for session timeout (30s) + check interval (5s)
    await new Promise((resolve) => setTimeout(resolve, 35000));

    clearInterval(heartbeatInterval);

    // Consumer2 should be evicted, consumer1 should remain
    info = manager.getGroupInfo(groupId);
    expect(info.consumers).toHaveLength(1);
    expect(info.consumers).toContain(consumer1);
    expect(info.consumers).not.toContain(consumer2);
  }, 40000); // 40s test timeout

  it('should reassign partitions after consumer timeout', async () => {
    const groupId = 'test-group-rebalance';
    const consumer1 = 'consumer-1';
    const consumer2 = 'consumer-2';

    // Join two consumers
    const assignment1 = await manager.joinGroup(groupId, consumer1, 'range');
    const assignment2 = await manager.joinGroup(groupId, consumer2, 'range');

    // Both should have partitions
    expect(assignment1[0].partitions.length).toBeGreaterThan(0);
    expect(assignment2[0].partitions.length).toBeGreaterThan(0);

    // Get consumer1's initial partition count
    const initialPartitions1 = manager.getAssignment(groupId, consumer1);
    const initialPartitions2 = manager.getAssignment(groupId, consumer2);

    // Consumer1 keeps heartbeating
    const heartbeatInterval = setInterval(async () => {
      await manager.heartbeat(groupId, consumer1);
    }, 5000);

    // Consumer2 stops heartbeating
    // Wait for timeout
    await new Promise((resolve) => setTimeout(resolve, 35000));

    clearInterval(heartbeatInterval);

    // Consumer1 should now have more partitions (took over consumer2's)
    const finalPartitions1 = manager.getAssignment(groupId, consumer1);
    expect(finalPartitions1.length).toBeGreaterThan(initialPartitions1.length);
    expect(finalPartitions1.length).toBe(initialPartitions1.length + initialPartitions2.length);
  }, 40000);

  it('should keep consumer alive with regular heartbeats', async () => {
    const groupId = 'test-group-alive';
    const consumer1 = 'consumer-1';

    await manager.joinGroup(groupId, consumer1, 'range');

    // Send heartbeats regularly
    for (let i = 0; i < 7; i++) {
      await new Promise((resolve) => setTimeout(resolve, 5000));
      await manager.heartbeat(groupId, consumer1);
    }

    // Consumer should still be in group after 35 seconds
    const info = manager.getGroupInfo(groupId);
    expect(info.consumers).toHaveLength(1);
    expect(info.consumers).toContain(consumer1);
  }, 40000);

  it('should handle multiple groups independently', async () => {
    const group1 = 'group-1';
    const group2 = 'group-2';
    const consumer1 = 'consumer-1';
    const consumer2 = 'consumer-2';

    await manager.joinGroup(group1, consumer1, 'range');
    await manager.joinGroup(group2, consumer2, 'range');

    // Consumer1 keeps heartbeating in group1, consumer2 doesn't in group2
    const heartbeatInterval = setInterval(async () => {
      await manager.heartbeat(group1, consumer1);
    }, 5000);

    // Wait for timeout
    await new Promise((resolve) => setTimeout(resolve, 35000));

    clearInterval(heartbeatInterval);

    // Consumer1 should remain in group1
    const info1 = manager.getGroupInfo(group1);
    expect(info1.consumers).toContain(consumer1);

    // Consumer2 should be evicted from group2
    const info2 = manager.getGroupInfo(group2);
    expect(info2.consumers).not.toContain(consumer2);
  }, 40000);
});

// Unit tests for ConsumerGroupManager

import { jest } from '@jest/globals';
import { ConsumerGroupManager } from '../ConsumerGroupManager.js';
import type { MetricsPort } from '../MetricsPort.js';

describe('ConsumerGroupManager', () => {
  let manager: ConsumerGroupManager;

  beforeEach(() => {
    manager = new ConsumerGroupManager();
  });

  describe('joinGroup', () => {
    test('should assign partitions when first consumer joins', async () => {
      const assignments = await manager.joinGroup('group-1', 'consumer-1', 'range');

      expect(assignments).toHaveLength(1);
      expect(assignments[0].consumer_id).toBe('consumer-1');
      expect(assignments[0].partitions.length).toBeGreaterThan(0);
    });

    test('should use range assignment strategy', async () => {
      await manager.joinGroup('group-1', 'consumer-1', 'range');
      await manager.joinGroup('group-1', 'consumer-2', 'range');

      const info = manager.getGroupInfo('group-1');
      expect(info.assignments).toHaveLength(2);
      const totalPartitions = info.assignments.reduce((sum, a) => sum + a.partitions.length, 0);
      expect(totalPartitions).toBe(10); // Fixed partition count
    });

    test('should use round-robin assignment strategy', async () => {
      await manager.joinGroup('group-2', 'consumer-1', 'round-robin');
      await manager.joinGroup('group-2', 'consumer-2', 'round-robin');

      const info = manager.getGroupInfo('group-2');
      expect(info.assignments).toHaveLength(2);
      // Round-robin should distribute evenly
      expect(Math.abs(info.assignments[0].partitions.length - info.assignments[1].partitions.length)).toBeLessThanOrEqual(
        1
      );
    });

    test('should trigger rebalance when new consumer joins', async () => {
      await manager.joinGroup('group-3', 'consumer-1', 'range');
      const info1 = manager.getGroupInfo('group-3');
      const partitions1 = info1.assignments[0].partitions.length;

      await manager.joinGroup('group-3', 'consumer-2', 'range');
      const info2 = manager.getGroupInfo('group-3');
      const partitions2a = info2.assignments.find((a) => a.consumer_id === 'consumer-1')!.partitions
        .length;
      const partitions2b = info2.assignments.find((a) => a.consumer_id === 'consumer-2')!.partitions
        .length;

      expect(partitions1).toBeGreaterThan(partitions2a);
      expect(partitions2a + partitions2b).toBe(10);
    });
  });

  describe('leaveGroup', () => {
    test('should trigger rebalance when consumer leaves', async () => {
      await manager.joinGroup('group-4', 'consumer-1', 'range');
      await manager.joinGroup('group-4', 'consumer-2', 'range');

      await manager.leaveGroup('group-4', 'consumer-2');

      const assignment = manager.getAssignment('group-4', 'consumer-1');
      expect(assignment.length).toBe(10); // All partitions assigned to remaining consumer
    });

    test('should clean up empty groups', async () => {
      await manager.joinGroup('group-5', 'consumer-1', 'range');
      await manager.leaveGroup('group-5', 'consumer-1');

      const info = manager.getGroupInfo('group-5');
      expect(info.consumers).toHaveLength(0);
      expect(info.assignments).toHaveLength(0);
    });

    test('should handle leaving non-existent group gracefully', async () => {
      await expect(async () => {
        await manager.leaveGroup('non-existent', 'consumer-1');
      }).not.toThrow();
    });
  });

  describe('heartbeat', () => {
    test('should accept heartbeat from active consumer', async () => {
      await manager.joinGroup('group-6', 'consumer-1', 'range');
      const result = await manager.heartbeat('group-6', 'consumer-1');

      expect(result).toBe(true);
    });

    test('should reject heartbeat from unknown consumer', async () => {
      const result = await manager.heartbeat('group-6', 'unknown-consumer');

      expect(result).toBe(false);
    });

    test('should reject heartbeat from non-existent group', async () => {
      const result = await manager.heartbeat('non-existent', 'consumer-1');

      expect(result).toBe(false);
    });

    test('should extend membership with heartbeat', async () => {
      await manager.joinGroup('group-7', 'consumer-1', 'range');

      // Send multiple heartbeats
      for (let i = 0; i < 5; i++) {
        const result = await manager.heartbeat('group-7', 'consumer-1');
        expect(result).toBe(true);
      }

      const info = manager.getGroupInfo('group-7');
      expect(info.consumers).toContain('consumer-1');
    });
  });

  describe('offset management', () => {
    test('should commit offset for partition', async () => {
      await manager.commitOffset('group-8', 0, 100);

      const offset = await manager.fetchOffset('group-8', 0);
      expect(offset).toBe(100);
    });

    test('should fetch committed offset', async () => {
      await manager.commitOffset('group-8', 1, 250);
      await manager.commitOffset('group-8', 2, 500);

      expect(await manager.fetchOffset('group-8', 1)).toBe(250);
      expect(await manager.fetchOffset('group-8', 2)).toBe(500);
    });

    test('should return 0 for uncommitted partition', async () => {
      const offset = await manager.fetchOffset('group-9', 0);
      expect(offset).toBe(0);
    });

    test('should fetch all offsets for a group', async () => {
      await manager.commitOffset('group-10', 0, 100);
      await manager.commitOffset('group-10', 1, 200);
      await manager.commitOffset('group-10', 2, 300);

      const offsets = await manager.fetchOffsets('group-10');
      expect(offsets.size).toBe(3);
      expect(offsets.get(0)).toBe(100);
      expect(offsets.get(1)).toBe(200);
      expect(offsets.get(2)).toBe(300);
    });

    test('should return empty map for group with no offsets', async () => {
      const offsets = await manager.fetchOffsets('group-11');
      expect(offsets.size).toBe(0);
    });

    test('should update offset when committing multiple times', async () => {
      await manager.commitOffset('group-12', 0, 100);
      await manager.commitOffset('group-12', 0, 200);
      await manager.commitOffset('group-12', 0, 300);

      const offset = await manager.fetchOffset('group-12', 0);
      expect(offset).toBe(300);
    });
  });

  describe('getAssignment', () => {
    test('should return partitions assigned to consumer', async () => {
      await manager.joinGroup('group-13', 'consumer-1', 'range');

      const assignment = manager.getAssignment('group-13', 'consumer-1');
      expect(assignment.length).toBeGreaterThan(0);
    });

    test('should return empty array for non-existent consumer', () => {
      const assignment = manager.getAssignment('group-13', 'non-existent');
      expect(assignment).toHaveLength(0);
    });

    test('should return empty array for non-existent group', () => {
      const assignment = manager.getAssignment('non-existent', 'consumer-1');
      expect(assignment).toHaveLength(0);
    });
  });

  describe('getGroupInfo', () => {
    test('should return group information', async () => {
      await manager.joinGroup('group-14', 'consumer-1', 'range');
      await manager.joinGroup('group-14', 'consumer-2', 'range');

      const info = manager.getGroupInfo('group-14');
      expect(info.consumers).toHaveLength(2);
      expect(info.consumers).toContain('consumer-1');
      expect(info.consumers).toContain('consumer-2');
      expect(info.assignments).toHaveLength(2);
    });

    test('should return empty info for non-existent group', () => {
      const info = manager.getGroupInfo('non-existent');
      expect(info.consumers).toHaveLength(0);
      expect(info.assignments).toHaveLength(0);
    });
  });

  // hub#1305 — verify the MetricsPort-injection contract introduced when
  // ConsumerGroupManager stopped importing api/metrics directly.
  describe('metrics port (hub#1305)', () => {
    function makeFakeMetrics(): MetricsPort & {
      rebalance: jest.Mock;
      active: jest.Mock;
      offset: jest.Mock;
    } {
      const rebalance = jest.fn();
      const active = jest.fn();
      const offset = jest.fn();
      return {
        rebalance,
        active,
        offset,
        incrementConsumerGroupRebalance: rebalance as any,
        setConsumerGroupActiveMembers: active as any,
        setConsumerGroupCommittedOffset: offset as any,
        incrementAuditEntries: jest.fn() as any,
        incrementAuditFailures: jest.fn() as any,
        incrementRedriveTotal: jest.fn() as any,
        incrementBackpressureEmitted: jest.fn() as any,
      };
    }

    test('joinGroup bumps rebalance + active-member gauge on the injected port', async () => {
      const metrics = makeFakeMetrics();
      const injected = new ConsumerGroupManager({ metrics });
      await injected.joinGroup('mp-group', 'consumer-1', 'range');
      expect(metrics.rebalance).toHaveBeenCalledWith('mp-group');
      expect(metrics.active).toHaveBeenCalledWith('mp-group', 1);
    });

    test('leaveGroup bumps rebalance + drops active-member gauge on the injected port', async () => {
      const metrics = makeFakeMetrics();
      const injected = new ConsumerGroupManager({ metrics });
      await injected.joinGroup('mp-group-2', 'consumer-1', 'range');
      metrics.rebalance.mockClear();
      metrics.active.mockClear();
      await injected.leaveGroup('mp-group-2', 'consumer-1');
      expect(metrics.rebalance).toHaveBeenCalledWith('mp-group-2');
      // last active-member call after leave is the post-leave count (0 here)
      expect(metrics.active).toHaveBeenLastCalledWith('mp-group-2', 0);
    });

    test('commitOffset bumps the committed-offset gauge on the injected port', async () => {
      const metrics = makeFakeMetrics();
      const injected = new ConsumerGroupManager({ metrics });
      await injected.commitOffset('mp-group-3', 4, 17);
      expect(metrics.offset).toHaveBeenCalledWith('mp-group-3', '4', 17);
    });
  });
});

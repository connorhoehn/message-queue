// Unit tests for ConsumerGroupManager

import { ConsumerGroupManager } from '../ConsumerGroupManager.js';

describe('ConsumerGroupManager', () => {
  let manager: ConsumerGroupManager;

  beforeEach(() => {
    manager = new ConsumerGroupManager();
  });

  describe('joinGroup', () => {
    test('should assign partitions when first consumer joins', () => {
      const assignments = manager.joinGroup('group-1', 'consumer-1', 'range');

      expect(assignments).toHaveLength(1);
      expect(assignments[0].consumer_id).toBe('consumer-1');
      expect(assignments[0].partitions.length).toBeGreaterThan(0);
    });

    test('should use range assignment strategy', () => {
      manager.joinGroup('group-1', 'consumer-1', 'range');
      const assignments = manager.joinGroup('group-1', 'consumer-2', 'range');

      expect(assignments).toHaveLength(2);
      const totalPartitions = assignments.reduce((sum, a) => sum + a.partitions.length, 0);
      expect(totalPartitions).toBe(10); // Fixed partition count
    });

    test('should use round-robin assignment strategy', () => {
      manager.joinGroup('group-2', 'consumer-1', 'round-robin');
      const assignments = manager.joinGroup('group-2', 'consumer-2', 'round-robin');

      expect(assignments).toHaveLength(2);
      // Round-robin should distribute evenly
      expect(Math.abs(assignments[0].partitions.length - assignments[1].partitions.length)).toBeLessThanOrEqual(
        1
      );
    });

    test('should trigger rebalance when new consumer joins', () => {
      const assignments1 = manager.joinGroup('group-3', 'consumer-1', 'range');
      const partitions1 = assignments1[0].partitions.length;

      const assignments2 = manager.joinGroup('group-3', 'consumer-2', 'range');
      const partitions2a = assignments2.find((a) => a.consumer_id === 'consumer-1')!.partitions
        .length;
      const partitions2b = assignments2.find((a) => a.consumer_id === 'consumer-2')!.partitions
        .length;

      expect(partitions1).toBeGreaterThan(partitions2a);
      expect(partitions2a + partitions2b).toBe(10);
    });
  });

  describe('leaveGroup', () => {
    test('should trigger rebalance when consumer leaves', () => {
      manager.joinGroup('group-4', 'consumer-1', 'range');
      manager.joinGroup('group-4', 'consumer-2', 'range');

      manager.leaveGroup('group-4', 'consumer-2');

      const assignment = manager.getAssignment('group-4', 'consumer-1');
      expect(assignment.length).toBe(10); // All partitions assigned to remaining consumer
    });

    test('should clean up empty groups', () => {
      manager.joinGroup('group-5', 'consumer-1', 'range');
      manager.leaveGroup('group-5', 'consumer-1');

      const info = manager.getGroupInfo('group-5');
      expect(info.consumers).toHaveLength(0);
      expect(info.assignments).toHaveLength(0);
    });

    test('should handle leaving non-existent group gracefully', () => {
      expect(() => {
        manager.leaveGroup('non-existent', 'consumer-1');
      }).not.toThrow();
    });
  });

  describe('heartbeat', () => {
    test('should accept heartbeat from active consumer', () => {
      manager.joinGroup('group-6', 'consumer-1', 'range');
      const result = manager.heartbeat('group-6', 'consumer-1');

      expect(result).toBe(true);
    });

    test('should reject heartbeat from unknown consumer', () => {
      const result = manager.heartbeat('group-6', 'unknown-consumer');

      expect(result).toBe(false);
    });

    test('should reject heartbeat from non-existent group', () => {
      const result = manager.heartbeat('non-existent', 'consumer-1');

      expect(result).toBe(false);
    });

    test('should extend membership with heartbeat', () => {
      manager.joinGroup('group-7', 'consumer-1', 'range');

      // Send multiple heartbeats
      for (let i = 0; i < 5; i++) {
        const result = manager.heartbeat('group-7', 'consumer-1');
        expect(result).toBe(true);
      }

      const info = manager.getGroupInfo('group-7');
      expect(info.consumers).toContain('consumer-1');
    });
  });

  describe('offset management', () => {
    test('should commit offset for partition', () => {
      manager.commitOffset('group-8', 0, 100);

      const offset = manager.fetchOffset('group-8', 0);
      expect(offset).toBe(100);
    });

    test('should fetch committed offset', () => {
      manager.commitOffset('group-8', 1, 250);
      manager.commitOffset('group-8', 2, 500);

      expect(manager.fetchOffset('group-8', 1)).toBe(250);
      expect(manager.fetchOffset('group-8', 2)).toBe(500);
    });

    test('should return 0 for uncommitted partition', () => {
      const offset = manager.fetchOffset('group-9', 0);
      expect(offset).toBe(0);
    });

    test('should fetch all offsets for a group', () => {
      manager.commitOffset('group-10', 0, 100);
      manager.commitOffset('group-10', 1, 200);
      manager.commitOffset('group-10', 2, 300);

      const offsets = manager.fetchOffsets('group-10');
      expect(offsets.size).toBe(3);
      expect(offsets.get(0)).toBe(100);
      expect(offsets.get(1)).toBe(200);
      expect(offsets.get(2)).toBe(300);
    });

    test('should return empty map for group with no offsets', () => {
      const offsets = manager.fetchOffsets('group-11');
      expect(offsets.size).toBe(0);
    });

    test('should update offset when committing multiple times', () => {
      manager.commitOffset('group-12', 0, 100);
      manager.commitOffset('group-12', 0, 200);
      manager.commitOffset('group-12', 0, 300);

      const offset = manager.fetchOffset('group-12', 0);
      expect(offset).toBe(300);
    });
  });

  describe('getAssignment', () => {
    test('should return partitions assigned to consumer', () => {
      manager.joinGroup('group-13', 'consumer-1', 'range');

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
    test('should return group information', () => {
      manager.joinGroup('group-14', 'consumer-1', 'range');
      manager.joinGroup('group-14', 'consumer-2', 'range');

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
});

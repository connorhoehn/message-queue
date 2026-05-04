// Consumer group coordination

import logger from '../logger.js';

export interface Consumer {
  consumer_id: string;
  group_id: string;
  joined_at: number;
  last_heartbeat: number;
}

export interface PartitionAssignment {
  consumer_id: string;
  partitions: number[];
}

export type AssignmentStrategy = 'range' | 'round-robin';

export class ConsumerGroupManager {
  private groups: Map<string, Map<string, Consumer>> = new Map(); // group_id -> consumer_id -> Consumer
  private assignments: Map<string, PartitionAssignment[]> = new Map(); // group_id -> assignments
  private offsets: Map<string, Map<number, number>> = new Map(); // group_id -> partition -> offset
  private readonly sessionTimeoutMs = 30000; // 30 seconds
  private readonly heartbeatIntervalMs = 10000; // 10 seconds

  joinGroup(
    groupId: string,
    consumerId: string,
    strategy: AssignmentStrategy = 'range'
  ): PartitionAssignment[] {
    let group = this.groups.get(groupId);
    if (!group) {
      group = new Map();
      this.groups.set(groupId, group);
    }

    const now = Date.now();
    group.set(consumerId, {
      consumer_id: consumerId,
      group_id: groupId,
      joined_at: now,
      last_heartbeat: now,
    });

    logger.info({ group_id: groupId, consumer_id: consumerId }, 'Consumer joined group');

    // Trigger rebalance
    return this.rebalance(groupId, strategy);
  }

  leaveGroup(groupId: string, consumerId: string): void {
    const group = this.groups.get(groupId);
    if (!group) return;

    group.delete(consumerId);
    logger.info({ group_id: groupId, consumer_id: consumerId }, 'Consumer left group');

    if (group.size === 0) {
      this.groups.delete(groupId);
      this.assignments.delete(groupId);
    } else {
      // Trigger rebalance
      this.rebalance(groupId, 'range');
    }
  }

  heartbeat(groupId: string, consumerId: string): boolean {
    const group = this.groups.get(groupId);
    if (!group) return false;

    const consumer = group.get(consumerId);
    if (!consumer) return false;

    consumer.last_heartbeat = Date.now();
    return true;
  }

  private rebalance(groupId: string, strategy: AssignmentStrategy): PartitionAssignment[] {
    const group = this.groups.get(groupId);
    if (!group || group.size === 0) {
      this.assignments.set(groupId, []);
      return [];
    }

    const consumers = Array.from(group.keys()).sort();
    const partitionCount = 10; // Fixed partition count for now
    const assignments: PartitionAssignment[] = [];

    if (strategy === 'range') {
      const partitionsPerConsumer = Math.floor(partitionCount / consumers.length);
      const remainder = partitionCount % consumers.length;

      let partitionIndex = 0;
      for (let i = 0; i < consumers.length; i++) {
        const count = partitionsPerConsumer + (i < remainder ? 1 : 0);
        const partitions: number[] = [];
        for (let j = 0; j < count; j++) {
          partitions.push(partitionIndex++);
        }
        assignments.push({
          consumer_id: consumers[i],
          partitions,
        });
      }
    } else {
      // Round-robin
      const consumerPartitions: Map<string, number[]> = new Map();
      for (const consumerId of consumers) {
        consumerPartitions.set(consumerId, []);
      }

      for (let partition = 0; partition < partitionCount; partition++) {
        const consumerIndex = partition % consumers.length;
        const consumerId = consumers[consumerIndex];
        consumerPartitions.get(consumerId)!.push(partition);
      }

      for (const [consumer_id, partitions] of consumerPartitions.entries()) {
        assignments.push({ consumer_id, partitions });
      }
    }

    this.assignments.set(groupId, assignments);

    logger.info(
      { group_id: groupId, strategy, assignments: assignments.length },
      'Rebalance completed'
    );

    return assignments;
  }

  getAssignment(groupId: string, consumerId: string): number[] {
    const assignments = this.assignments.get(groupId);
    if (!assignments) return [];

    const assignment = assignments.find((a) => a.consumer_id === consumerId);
    return assignment?.partitions ?? [];
  }

  commitOffset(groupId: string, partition: number, offset: number): void {
    let groupOffsets = this.offsets.get(groupId);
    if (!groupOffsets) {
      groupOffsets = new Map();
      this.offsets.set(groupId, groupOffsets);
    }

    groupOffsets.set(partition, offset);

    logger.debug({ group_id: groupId, partition, offset }, 'Offset committed');
  }

  fetchOffset(groupId: string, partition: number): number {
    const groupOffsets = this.offsets.get(groupId);
    return groupOffsets?.get(partition) ?? 0;
  }

  fetchOffsets(groupId: string): Map<number, number> {
    return this.offsets.get(groupId) ?? new Map();
  }

  pruneExpiredConsumers(): void {
    const now = Date.now();
    for (const [groupId, group] of this.groups.entries()) {
      const expiredConsumers: string[] = [];

      for (const [consumerId, consumer] of group.entries()) {
        if (now - consumer.last_heartbeat > this.sessionTimeoutMs) {
          expiredConsumers.push(consumerId);
        }
      }

      for (const consumerId of expiredConsumers) {
        logger.warn({ group_id: groupId, consumer_id: consumerId }, 'Consumer expired');
        this.leaveGroup(groupId, consumerId);
      }
    }
  }

  getGroupInfo(groupId: string): { consumers: string[]; assignments: PartitionAssignment[] } {
    const group = this.groups.get(groupId);
    const assignments = this.assignments.get(groupId) ?? [];

    return {
      consumers: group ? Array.from(group.keys()) : [],
      assignments,
    };
  }
}

export const consumerGroupManager = new ConsumerGroupManager();

// Prune expired consumers every 10 seconds
setInterval(() => {
  consumerGroupManager.pruneExpiredConsumers();
}, 10000);

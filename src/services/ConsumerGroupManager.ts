// Consumer group coordination

import type {
  ConsumerGroup,
  JoinResult,
  HeartbeatResult,
} from 'distributed-core/dist/messaging/queue/ConsumerGroup.js';
import { InMemoryConsumerGroup } from 'distributed-core/dist/messaging/queue/ConsumerGroup.js';
import type { Assignor } from 'distributed-core/dist/messaging/queue/Assignor.js';
import { RangeAssignor, RoundRobinAssignor } from 'distributed-core/dist/messaging/queue/Assignor.js';
import { InMemoryOffsetStore } from 'distributed-core/dist/messaging/queue/OffsetStore.js';
import { loadConfig } from '../config.js';
import logger from '../logger.js';
import { metricsCollector } from '../api/metrics.js';

export interface PartitionAssignment {
  consumer_id: string;
  partitions: number[];
}

export type AssignmentStrategy = 'range' | 'round-robin';

export class ConsumerGroupManager {
  // distributed-core ConsumerGroup instances keyed by groupId
  private groups: Map<string, ConsumerGroup> = new Map();
  // Shared offset store across all groups
  private readonly offsetStore = new InMemoryOffsetStore();
  private readonly sessionTimeoutMs = 30000; // 30 seconds

  async joinGroup(
    groupId: string,
    consumerId: string,
    strategy: AssignmentStrategy = 'range'
  ): Promise<PartitionAssignment[]> {
    let group = this.groups.get(groupId);
    if (!group) {
      group = this.createGroup(groupId, strategy);
      this.groups.set(groupId, group);
    }

    const result: JoinResult = await group.join({ memberId: consumerId });

    // Increment rebalance metric (join triggers rebalance in distributed-core)
    metricsCollector.incrementConsumerGroupRebalance();

    logger.info(
      { group_id: groupId, consumer_id: consumerId, partitions: result.partitions },
      'Consumer joined group'
    );

    // Convert distributed-core format to our API format
    return [
      {
        consumer_id: consumerId,
        partitions: result.partitions.map((p: string) => parseInt(p, 10)),
      },
    ];
  }

  private createGroup(groupId: string, strategy: AssignmentStrategy): ConsumerGroup {
    const assignor: Assignor =
      strategy === 'round-robin' ? new RoundRobinAssignor() : new RangeAssignor();

    const config = loadConfig();
    const partitions = Array.from({ length: config.consumerGroupPartitions }, (_, i) => String(i));

    return new InMemoryConsumerGroup({
      groupId,
      assignor,
      partitions,
      sessionTimeoutMs: this.sessionTimeoutMs,
      offsetStore: this.offsetStore,
    });
  }

  async leaveGroup(groupId: string, consumerId: string): Promise<void> {
    const group = this.groups.get(groupId);
    if (!group) return;

    await group.leave(consumerId);

    // Increment rebalance metric (leave triggers rebalance in distributed-core)
    metricsCollector.incrementConsumerGroupRebalance();

    logger.info({ group_id: groupId, consumer_id: consumerId }, 'Consumer left group');

    // Check if group is now empty and clean up
    const membership = group.current();
    if (membership.members.length === 0) {
      await group.drop();
      this.groups.delete(groupId);
    }
  }

  async heartbeat(groupId: string, consumerId: string): Promise<boolean> {
    const group = this.groups.get(groupId);
    if (!group) return false;

    const result: HeartbeatResult = await group.heartbeat(consumerId);
    return result.ok;
  }


  getAssignment(groupId: string, consumerId: string): number[] {
    const group = this.groups.get(groupId);
    if (!group) return [];

    const partitions = group.getAssignment(consumerId);
    if (!partitions) return [];

    return partitions.map((p: string) => parseInt(p, 10));
  }

  async commitOffset(groupId: string, partition: number, offset: number): Promise<void> {
    await this.offsetStore.commit(groupId, String(partition), offset);
    logger.debug({ group_id: groupId, partition, offset }, 'Offset committed');
  }

  async fetchOffset(groupId: string, partition: number): Promise<number> {
    const committed = await this.offsetStore.fetch(groupId, String(partition));
    return committed?.offset ?? 0;
  }

  async fetchOffsets(groupId: string): Promise<Map<number, number>> {
    const partitionIds = await this.offsetStore.listPartitionsForGroup(groupId);
    const result = new Map<number, number>();

    for (const partitionId of partitionIds) {
      const committed = await this.offsetStore.fetch(groupId, partitionId);
      if (committed) {
        result.set(parseInt(partitionId, 10), committed.offset);
      }
    }

    return result;
  }

  // Expiration handled internally by InMemoryConsumerGroup's sessionTimeoutMs
  // No manual pruning needed

  getGroupInfo(groupId: string): { consumers: string[]; assignments: PartitionAssignment[] } {
    const group = this.groups.get(groupId);
    if (!group) {
      return { consumers: [], assignments: [] };
    }

    const membership = group.current();
    const assignments: PartitionAssignment[] = membership.assignment.map(
      ([memberId, partitions]: readonly [string, readonly string[]]) => ({
        consumer_id: memberId,
        partitions: partitions.map((p: string) => parseInt(p, 10)),
      })
    );

    return {
      consumers: Array.from(membership.members),
      assignments,
    };
  }
}

export const consumerGroupManager = new ConsumerGroupManager();

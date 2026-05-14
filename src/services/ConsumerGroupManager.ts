// Consumer group coordination
//
// Wave 3 (MQ-5/MQ-7): Raft-replicated consumer groups removed. Each MQ
// node manages its own consumer-group membership in-process; durable
// committed offsets live in DDB (ConsumerOffsetStore, Phase 6) so a
// restarted consumer can resume from the last commit. Cross-node
// rebalance is out of scope; multi-node deploys route a queue's
// consumer-group traffic to one owner via the ResourceRouter +
// HashPlacement so membership stays single-node-authoritative.

import type {
  ConsumerGroup,
  JoinResult,
  HeartbeatResult,
  Assignor,
} from 'distributed-core/dist/messaging/queue/index';
import {
  InMemoryConsumerGroup,
  RangeAssignor,
  RoundRobinAssignor,
  InMemoryOffsetStore,
} from 'distributed-core/dist/messaging/queue/index';
import { loadConfig } from '../config.js';
import logger from '../logger.js';
import { metricsCollector } from '../api/metrics.js';

export interface PartitionAssignment {
  consumer_id: string;
  partitions: number[];
  generation?: number; // Fencing token for detecting stale consumers
}

export type AssignmentStrategy = 'range' | 'round-robin';

export class ConsumerGroupManager {
  // distributed-core ConsumerGroup instances keyed by groupId
  private groups: Map<string, ConsumerGroup> = new Map();
  // Shared offset store across all groups (durable when DDB-wired
  // in Phase 6 via ConsumerOffsetStore).
  private readonly offsetStore = new InMemoryOffsetStore();
  private readonly sessionTimeoutMs = 30000; // 30 seconds
  // Track last heartbeat time for session timeout detection
  private readonly heartbeatTracker = new Map<string, Map<string, number>>(); // groupId -> consumerId -> lastHeartbeatMs
  private sessionTimeoutCheckInterval?: NodeJS.Timeout;

  constructor() {
    // Start periodic session timeout check
    this.sessionTimeoutCheckInterval = setInterval(() => {
      this.checkSessionTimeouts();
    }, 5000); // Check every 5 seconds
  }

  private async checkSessionTimeouts(): Promise<void> {
    const now = Date.now();

    for (const [groupId, consumers] of this.heartbeatTracker) {
      const group = this.groups.get(groupId);
      if (!group) {
        this.heartbeatTracker.delete(groupId);
        continue;
      }

      for (const [consumerId, lastHeartbeat] of consumers) {
        if (now - lastHeartbeat > this.sessionTimeoutMs) {
          logger.warn(
            { group_id: groupId, consumer_id: consumerId, timeout_ms: this.sessionTimeoutMs },
            'Consumer session timeout - evicting from group'
          );

          // Evict the consumer
          await this.leaveGroup(groupId, consumerId);
          consumers.delete(consumerId);
        }
      }
    }
  }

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

    // Track initial heartbeat
    if (!this.heartbeatTracker.has(groupId)) {
      this.heartbeatTracker.set(groupId, new Map());
    }
    this.heartbeatTracker.get(groupId)!.set(consumerId, Date.now());

    // Increment rebalance metric (join triggers rebalance in distributed-core)
    metricsCollector.incrementConsumerGroupRebalance();

    logger.info(
      { group_id: groupId, consumer_id: consumerId, partitions: result.partitions },
      'Consumer joined group'
    );

    // Convert distributed-core format to our API format, including generation for fencing
    return [
      {
        consumer_id: consumerId,
        partitions: result.partitions.map((p: string) => parseInt(p, 10)),
        generation: result.generation, // Fencing token to detect stale consumers
      },
    ];
  }

  private createGroup(groupId: string, strategy: AssignmentStrategy): ConsumerGroup {
    const assignor: Assignor =
      strategy === 'round-robin' ? new RoundRobinAssignor() : new RangeAssignor();

    const config = loadConfig();
    const partitions = Array.from({ length: config.consumerGroupPartitions }, (_, i) => String(i));

    logger.info({ groupId, strategy }, 'Creating in-process consumer group');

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

    // Remove from heartbeat tracker
    const consumers = this.heartbeatTracker.get(groupId);
    if (consumers) {
      consumers.delete(consumerId);
    }

    // Increment rebalance metric (leave triggers rebalance in distributed-core)
    metricsCollector.incrementConsumerGroupRebalance();

    logger.info({ group_id: groupId, consumer_id: consumerId }, 'Consumer left group');

    // Check if group is now empty and clean up
    const membership = group.current();
    if (membership.members.length === 0) {
      await group.drop();
      this.groups.delete(groupId);
      this.heartbeatTracker.delete(groupId);
    }
  }

  async heartbeat(groupId: string, consumerId: string): Promise<boolean> {
    const group = this.groups.get(groupId);
    if (!group) return false;

    const result: HeartbeatResult = await group.heartbeat(consumerId);

    // Update heartbeat timestamp
    if (result.ok) {
      if (!this.heartbeatTracker.has(groupId)) {
        this.heartbeatTracker.set(groupId, new Map());
      }
      this.heartbeatTracker.get(groupId)!.set(consumerId, Date.now());
    }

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

  async shutdown(): Promise<void> {
    // Stop session timeout check interval
    if (this.sessionTimeoutCheckInterval) {
      clearInterval(this.sessionTimeoutCheckInterval);
      this.sessionTimeoutCheckInterval = undefined;
    }

    // Stop all consumer groups
    for (const [groupId, group] of this.groups.entries()) {
      try {
        await group.drop();
        logger.info({ groupId }, 'Consumer group dropped');
      } catch (error) {
        logger.error({ groupId, error }, 'Error dropping consumer group');
      }
    }
    this.groups.clear();
    this.heartbeatTracker.clear();
  }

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

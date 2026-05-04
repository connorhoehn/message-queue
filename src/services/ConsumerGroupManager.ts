// Consumer group coordination

import type {
  ConsumerGroup,
  JoinResult,
  HeartbeatResult,
  Assignor,
  ConsumerGroupRebalanceEvent,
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
import { webhookManager } from './WebhookManager.js';

export interface PartitionAssignment {
  consumer_id: string;
  partitions: number[];
}

export type AssignmentStrategy = 'range' | 'round-robin';

export interface RebalanceCallback {
  (event: { generation: number; revokedPartitions: number[]; assignedPartitions: number[] }): Promise<void>;
}

export class ConsumerGroupManager {
  // distributed-core ConsumerGroup instances keyed by groupId
  private groups: Map<string, ConsumerGroup> = new Map();
  // Shared offset store across all groups
  private readonly offsetStore = new InMemoryOffsetStore();
  private readonly sessionTimeoutMs = 30000; // 30 seconds
  // Revoke callbacks per group + consumer
  private readonly revokeCallbacks: Map<string, Map<string, RebalanceCallback>> = new Map();
  // Track current generation per group
  private readonly generations: Map<string, number> = new Map();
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

  shutdown(): void {
    if (this.sessionTimeoutCheckInterval) {
      clearInterval(this.sessionTimeoutCheckInterval);
      this.sessionTimeoutCheckInterval = undefined;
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

    const group = new InMemoryConsumerGroup({
      groupId,
      assignor,
      partitions,
      sessionTimeoutMs: this.sessionTimeoutMs,
      offsetStore: this.offsetStore,
    });

    // Track old assignments for revoke calculation
    const groupOldAssignments = new Map<string, Set<string>>();

    // Wire rebalance listener to invoke revoke callbacks
    group.on('rebalance', async (event: ConsumerGroupRebalanceEvent) => {
      const oldGeneration = this.generations.get(groupId) ?? 0;
      this.generations.set(groupId, event.generation);

      logger.info(
        {
          group_id: groupId,
          generation: event.generation,
          old_generation: oldGeneration,
          assignment: event.assignment,
        },
        'Consumer group rebalance triggered'
      );

      // Trigger webhook for consumer group rebalance
      await webhookManager.triggerEvent(groupId, 'consumer_group_rebalanced', {
        generation: event.generation,
        member_count: event.assignment.length,
        assignment: event.assignment.map(([memberId, partitions]) => ({
          member_id: memberId,
          partition_count: partitions.length,
        })),
      });

      // Call revoke callbacks for consumers that are losing partitions
      const callbacks = this.revokeCallbacks.get(groupId);
      if (callbacks) {
        // For each consumer, determine revoked partitions based on old assignments
        for (const [memberId, callback] of Array.from(callbacks.entries())) {
          const oldPartitions = groupOldAssignments.get(memberId) || new Set<string>();
          const newPartitions = new Set(
            event.assignment
              .find(([id]) => id === memberId)?.[1] || []
          );

          const revokedPartitions = Array.from(oldPartitions)
            .filter(p => !newPartitions.has(p))
            .map(p => parseInt(p, 10));

          const assignedPartitions = Array.from(newPartitions)
            .filter(p => !oldPartitions.has(p))
            .map(p => parseInt(p, 10));

          if (revokedPartitions.length > 0 || assignedPartitions.length > 0) {
            try {
              await callback({
                generation: event.generation,
                revokedPartitions,
                assignedPartitions,
              });
            } catch (err) {
              logger.error(
                { err, group_id: groupId, consumer_id: memberId },
                'Revoke callback failed'
              );
            }
          }
        }
      }

      // Update old assignments for next rebalance
      groupOldAssignments.clear();
      event.assignment.forEach(([memberId, partitions]) => {
        groupOldAssignments.set(memberId, new Set(partitions));
      });
    });

    return group;
  }

  async leaveGroup(groupId: string, consumerId: string): Promise<void> {
    const group = this.groups.get(groupId);
    if (!group) return;

    // Unregister revoke callback
    this.unregisterRevokeCallback(groupId, consumerId);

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
      this.revokeCallbacks.delete(groupId);
      this.generations.delete(groupId);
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

  // Expiration handled internally by InMemoryConsumerGroup's sessionTimeoutMs
  // No manual pruning needed

  getGroupInfo(groupId: string): {
    consumers: string[];
    assignments: PartitionAssignment[];
    generation?: number;
  } {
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
      generation: this.generations.get(groupId),
    };
  }

  /**
   * Register a callback to be invoked when a rebalance happens for this consumer.
   * The callback receives the current generation and lists of revoked/assigned partitions.
   * Use this to commit offsets before losing partitions.
   */
  registerRevokeCallback(groupId: string, consumerId: string, callback: RebalanceCallback): void {
    if (!this.revokeCallbacks.has(groupId)) {
      this.revokeCallbacks.set(groupId, new Map());
    }
    this.revokeCallbacks.get(groupId)!.set(consumerId, callback);

    logger.debug({ group_id: groupId, consumer_id: consumerId }, 'Revoke callback registered');
  }

  /**
   * Unregister a rebalance callback (typically called on leave).
   */
  unregisterRevokeCallback(groupId: string, consumerId: string): void {
    this.revokeCallbacks.get(groupId)?.delete(consumerId);
  }

  /**
   * Get the current generation number for a group (for fencing).
   */
  getGeneration(groupId: string): number | undefined {
    return this.generations.get(groupId);
  }
}

export const consumerGroupManager = new ConsumerGroupManager();

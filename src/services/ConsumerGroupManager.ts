// Consumer group coordination

import type {
  ConsumerGroup,
  JoinResult,
  HeartbeatResult,
  Assignor,
  RaftConsumerGroupNode,
  ConsumerGroupCommand,
} from 'distributed-core/dist/messaging/queue/index';
import {
  InMemoryConsumerGroup,
  RaftConsumerGroup,
  ConsumerGroupStateMachine,
  RangeAssignor,
  RoundRobinAssignor,
  InMemoryOffsetStore,
} from 'distributed-core/dist/messaging/queue/index';
import type { Cluster } from 'distributed-core';
import { loadConfig } from '../config.js';
import logger from '../logger.js';
import { metricsCollector } from '../api/metrics.js';

export interface PartitionAssignment {
  consumer_id: string;
  partitions: number[];
  generation?: number; // Fencing token for detecting stale consumers
}

export type AssignmentStrategy = 'range' | 'round-robin';

/**
 * Adapter to bridge Cluster's RaftEntityRegistry to RaftConsumerGroupNode interface
 */
class ClusterRaftAdapter implements RaftConsumerGroupNode {
  private readonly raftNode: any;

  constructor(cluster: Cluster) {
    // Access the internal raftNode from RaftEntityRegistry
    // @ts-expect-error - accessing private raftNode from RaftEntityRegistry
    this.raftNode = cluster.registry?.raftNode;
    if (!this.raftNode) {
      throw new Error('Cluster registry does not expose a raftNode');
    }
  }

  async propose(
    command: ConsumerGroupCommand,
    deadlineMs?: number
  ): Promise<{ index: number; result: unknown }> {
    // Propose the consumer group command through the Raft node
    const result = await this.raftNode.propose(command, deadlineMs);
    return { index: result.index, result: result.result };
  }

  on(event: 'entry-applied', listener: (info: { index: number; result: unknown }) => void): void {
    this.raftNode.on(event, listener);
  }

  off(event: 'entry-applied', listener: (info: { index: number; result: unknown }) => void): void {
    this.raftNode.off(event, listener);
  }
}

export class ConsumerGroupManager {
  // distributed-core ConsumerGroup instances keyed by groupId
  private groups: Map<string, ConsumerGroup> = new Map();
  // Shared offset store across all groups
  private readonly offsetStore = new InMemoryOffsetStore();
  private readonly sessionTimeoutMs = 30000; // 30 seconds
  private cluster: Cluster | null = null;
  // State machines per consumer group (for Raft-backed groups)
  private stateMachines: Map<string, ConsumerGroupStateMachine> = new Map();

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

    // Use RaftConsumerGroup if cluster is configured
    if (this.cluster) {
      // Get cluster members for Raft config
      const members = this.cluster.clusterManager.getAliveMembers().map((m) => m.id);

      // Create state machine for this group (one per group)
      const stateMachine = new ConsumerGroupStateMachine({ members });
      this.stateMachines.set(groupId, stateMachine);

      // Create adapter to bridge Cluster to RaftConsumerGroupNode interface
      const adapter = new ClusterRaftAdapter(this.cluster);

      logger.info({ groupId, strategy, clusterMembers: members.length }, 'Creating Raft-backed consumer group');

      return new RaftConsumerGroup(adapter, {
        groupId,
        assignor,
        stateMachine,
        partitions,
        sessionTimeoutMs: this.sessionTimeoutMs,
        offsetStore: this.offsetStore,
      });
    }

    // Fallback to in-memory for single-node
    logger.info({ groupId, strategy }, 'Creating in-memory consumer group (single-node mode)');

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

  setCluster(cluster: Cluster): void {
    this.cluster = cluster;
    logger.info('ConsumerGroupManager wired to cluster - will create Raft-backed consumer groups');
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

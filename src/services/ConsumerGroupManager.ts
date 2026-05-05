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
import { MultiRaftCoordinator } from 'distributed-core';
import type { RaftGroup } from 'distributed-core';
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
 * Adapter to bridge RaftGroup to RaftConsumerGroupNode interface
 */
class RaftGroupAdapter implements RaftConsumerGroupNode {
  private readonly raftGroup: RaftGroup<ConsumerGroupCommand, unknown>;

  constructor(raftGroup: RaftGroup<ConsumerGroupCommand, unknown>) {
    this.raftGroup = raftGroup;
  }

  async propose(
    command: ConsumerGroupCommand,
    deadlineMs?: number
  ): Promise<{ index: number; result: unknown }> {
    // Propose through the RaftGroup directly
    const result = await this.raftGroup.propose(command, deadlineMs);
    return { index: result.index, result: result.result };
  }

  on(event: 'entry-applied', listener: (info: { index: number; result: unknown }) => void): void {
    this.raftGroup.on(event, listener);
  }

  off(event: 'entry-applied', listener: (info: { index: number; result: unknown }) => void): void {
    this.raftGroup.off(event, listener);
  }
}

export class ConsumerGroupManager {
  // distributed-core ConsumerGroup instances keyed by groupId
  private groups: Map<string, ConsumerGroup> = new Map();
  // Shared offset store across all groups
  private readonly offsetStore = new InMemoryOffsetStore();
  private readonly sessionTimeoutMs = 30000; // 30 seconds
  private cluster: Cluster | null = null;
  // MultiRaftCoordinator for consumer group Raft groups
  private multiRaftCoordinator: MultiRaftCoordinator | null = null;
  // Raft groups per consumer group (one Raft group per consumer group)
  private raftGroups: Map<string, RaftGroup<ConsumerGroupCommand, unknown>> = new Map();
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
      group = await this.createGroup(groupId, strategy);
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

  private async createGroup(groupId: string, strategy: AssignmentStrategy): Promise<ConsumerGroup> {
    const assignor: Assignor =
      strategy === 'round-robin' ? new RoundRobinAssignor() : new RangeAssignor();

    const config = loadConfig();
    const partitions = Array.from({ length: config.consumerGroupPartitions }, (_, i) => String(i));

    // Use RaftConsumerGroup if cluster is configured with MultiRaftCoordinator
    if (this.cluster && this.multiRaftCoordinator) {
      // Get cluster members for Raft config
      const members = this.cluster.clusterManager.getAliveMembers().map((m) => m.id);

      // Create state machine for this group (one per group)
      const stateMachine = new ConsumerGroupStateMachine({ members });

      logger.info({ groupId, strategy, clusterMembers: members.length }, 'Creating Raft-backed consumer group');

      // Create a Raft group for this consumer group
      const raftGroup = await this.multiRaftCoordinator.createGroup({
        groupId: `consumer-group-${groupId}`,
        members,
        stateMachine,
        getAliveMembers: () => this.cluster!.clusterManager.getAliveMembers().map((m) => m.id),
      });

      this.raftGroups.set(groupId, raftGroup);

      // Create adapter to bridge RaftGroup to RaftConsumerGroupNode interface
      const adapter = new RaftGroupAdapter(raftGroup);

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

  // Expiration handled internally by InMemoryConsumerGroup's sessionTimeoutMs
  // No manual pruning needed

  async setCluster(cluster: Cluster): Promise<void> {
    this.cluster = cluster;

    // Access the RPC router from the cluster's registry
    // @ts-expect-error - accessing internal raftNode from RaftEntityRegistry
    const raftNode = cluster.registry?.raftNode;
    if (!raftNode) {
      logger.warn('Cluster registry does not expose raftNode - falling back to in-memory consumer groups');
      return;
    }

    const rpcRouter = raftNode.rpcRouter;
    if (!rpcRouter) {
      logger.warn('RaftNode does not expose rpcRouter - falling back to in-memory consumer groups');
      return;
    }

    // Access transport from cluster (private field _transport)
    const transport = (cluster as any)._transport;
    if (!transport) {
      logger.warn('Cluster does not expose _transport - falling back to in-memory consumer groups');
      return;
    }

    // Get node ID from cluster
    const nodeId = cluster.clusterManager.localNodeId;

    // Determine data directory - use from config if available, otherwise temp
    const config = loadConfig();
    const dataDir = config.cluster?.raftDataDir
      ? `${config.cluster.raftDataDir}/consumer-groups`
      : `/tmp/consumer-groups-${nodeId}`;

    const snapshotThreshold = config.cluster?.raftSnapshotThreshold || 1000;

    this.multiRaftCoordinator = new MultiRaftCoordinator(
      nodeId,
      transport,
      cluster.clusterManager,
      rpcRouter,
      {
        dataDir,
        defaultRaftConfig: {
          dataDir, // Will be overridden per group
          snapshotThreshold,
          maxBatchSize: 100,
          preVoteEnabled: true,
          leaseReadEnabled: false,
          maxClockDriftMs: 500,
          staleReadsAllowed: false,
          proposalTimeoutMs: 5000,
          timerConfig: {
            electionTimeoutMinMs: 500,
            electionTimeoutMaxMs: 1500,
            heartbeatIntervalMs: 50,
          },
        },
      }
    );

    await this.multiRaftCoordinator.start();
    logger.info({ nodeId, dataDir }, 'ConsumerGroupManager wired to cluster with MultiRaftCoordinator - will create Raft-backed consumer groups');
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

    // Stop MultiRaftCoordinator
    if (this.multiRaftCoordinator) {
      await this.multiRaftCoordinator.stop();
      this.multiRaftCoordinator = null;
      logger.info('MultiRaftCoordinator stopped');
    }

    this.raftGroups.clear();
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

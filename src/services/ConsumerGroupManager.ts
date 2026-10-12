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
  OffsetStore as DcOffsetStore,
} from 'distributed-core/messaging-queue';
import {
  InMemoryConsumerGroup,
  RangeAssignor,
  RoundRobinAssignor,
} from 'distributed-core/messaging-queue';
import { PeriodicSweep } from 'distributed-core';
import { loadConfig } from '../config.js';
import logger from '../logger.js';
import { type MetricsPort, getDefaultMetricsPort } from './MetricsPort.js';
import { webhookManager } from './WebhookManager.js';
import type { ConsumerOffsetStore } from '../storage/ConsumerOffsetStore.js';
import { InMemoryConsumerOffsetStore } from '../storage/InMemoryConsumerOffsetStore.js';

export interface PartitionAssignment {
  consumer_id: string;
  partitions: number[];
  generation?: number; // Fencing token for detecting stale consumers
}

export type AssignmentStrategy = 'range' | 'round-robin';

export interface ConsumerGroupManagerOptions {
  /**
   * Phase 6 — durable consumer-offset store. Defaults to
   * InMemoryConsumerOffsetStore (process-local; identical to
   * pre-Phase-6 behavior). When wired to DdbConsumerOffsetStore via
   * the factory, committed offsets survive a restart.
   */
  consumerOffsets?: ConsumerOffsetStore;
  /**
   * Consumer session timeout. A member that has not heartbeated within
   * this window is evicted by the periodic sweep. Default 30s (Kafka's
   * `session.timeout.ms` order of magnitude). Tests shrink this so the
   * eviction path can be exercised in milliseconds instead of minutes.
   */
  sessionTimeoutMs?: number;
  /**
   * How often the session-timeout sweep runs. Default 5s.
   */
  sessionSweepIntervalMs?: number;
  /**
   * Metrics sink for consumer-group rebalance / active-member / committed-
   * offset counters. When omitted, resolves lazily to whatever
   * `setDefaultMetricsPort` has been wired with at the application
   * boundary (see `src/services/MetricsPort.ts`). Tests can pass a fake
   * to assert on the bump.
   */
  metrics?: MetricsPort;
}

/**
 * Adapter bridging our ConsumerOffsetStore over the
 * distributed-core OffsetStore contract that InMemoryConsumerGroup
 * consumes. Lets us swap durable offsets in without InMemoryConsumerGroup
 * needing to know about our DDB-backed store.
 *
 * Phase 6 implements the load-bearing subset (commit / fetch /
 * listPartitionsForGroup); listGroups / reset / remove are stubbed
 * because they're not exercised on MQ's consumer path today.
 */
class OffsetStoreAdapter implements DcOffsetStore {
  constructor(private readonly inner: ConsumerOffsetStore) {}

  async commit(groupId: string, partition: string, offset: number): Promise<void> {
    await this.inner.commit(groupId, partition, offset);
  }

  async fetch(
    groupId: string,
    partition: string,
  ): Promise<{ offset: number; committedAtMs: number } | null> {
    const rec = await this.inner.fetch(groupId, partition);
    if (!rec) return null;
    return { offset: rec.offset, committedAtMs: rec.committedAtMs };
  }

  async listPartitionsForGroup(groupId: string): Promise<string[]> {
    return this.inner.listPartitionsForGroup(groupId);
  }

  async listGroups(): Promise<ReadonlyArray<string>> {
    return this.inner.listGroups();
  }

  async reset(
    groupId: string,
    partition: string,
    target: 'earliest' | 'latest',
  ): Promise<void> {
    if (target === 'earliest') {
      await this.inner.commit(groupId, partition, 0);
      return;
    }
    // 'latest' requires a LatestOffsetResolver; MQ doesn't supply one
    // today, so this is the documented throw path.
    throw new Error(
      "OffsetStore.reset(target='latest') requires a LatestOffsetResolver; not wired in MQ",
    );
  }

  async remove(groupId: string, partition: string): Promise<boolean> {
    const existing = await this.inner.fetch(groupId, partition);
    if (!existing) return false;
    // ConsumerOffsetStore exposes clearGroup but not per-partition delete;
    // a single-partition delete would require an interface extension. For
    // today the only caller of remove() is group teardown, which is
    // covered by clearGroup at a higher level.
    return false;
  }
}

export class ConsumerGroupManager {
  // distributed-core ConsumerGroup instances keyed by groupId
  private groups: Map<string, ConsumerGroup> = new Map();
  // Shared offset store across all groups (durable when DDB-wired).
  // Not readonly so setConsumerOffsets() can hot-swap at boot.
  private consumerOffsets: ConsumerOffsetStore;
  private dcOffsetStore: DcOffsetStore;
  private readonly explicitMetrics?: MetricsPort;
  private readonly sessionTimeoutMs: number;
  // Track last heartbeat time for session timeout detection
  private readonly heartbeatTracker = new Map<string, Map<string, number>>(); // groupId -> consumerId -> lastHeartbeatMs
  private readonly sessionTimeoutSweep: PeriodicSweep;

  constructor(opts: ConsumerGroupManagerOptions = {}) {
    this.consumerOffsets = opts.consumerOffsets ?? new InMemoryConsumerOffsetStore();
    this.dcOffsetStore = new OffsetStoreAdapter(this.consumerOffsets);
    this.explicitMetrics = opts.metrics;
    this.sessionTimeoutMs = opts.sessionTimeoutMs ?? 30000; // 30 seconds
    // Start periodic session timeout check
    this.sessionTimeoutSweep = new PeriodicSweep({
      intervalMs: opts.sessionSweepIntervalMs ?? 5000,
      fn: () => this.checkSessionTimeouts(),
      onError: (err) => logger.warn({ err }, 'session timeout check failed'),
    });
    this.sessionTimeoutSweep.start();
  }

  // Lazy resolution mirrors AuditLog / QueueAuditLog — lets server/index.ts
  // wire setDefaultMetricsPort after this module is imported, without
  // forcing every construction site to pass a port explicitly.
  private get metrics(): MetricsPort {
    return this.explicitMetrics ?? getDefaultMetricsPort();
  }

  /**
   * Phase 6: hot-swap the ConsumerOffsetStore on the module-level
   * singleton. Called from server startup once the factory has resolved
   * the DDB-backed store. Not meant for unit-test isolation (use the
   * constructor option for that).
   */
  setConsumerOffsets(store: ConsumerOffsetStore): void {
    // Live group instances still hold a reference to the old
    // dcOffsetStore — they get rebuilt when a consumer next joins, which
    // for a fresh boot is always after this call.
    this.consumerOffsets = store;
    this.dcOffsetStore = new OffsetStoreAdapter(store);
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
    this.metrics.incrementConsumerGroupRebalance(groupId);

    // Update active-member gauge.
    const membershipAfterJoin = group.current();
    this.metrics.setConsumerGroupActiveMembers(groupId, membershipAfterJoin.members.length);

    logger.info(
      { group_id: groupId, consumer_id: consumerId, partitions: result.partitions },
      'Consumer joined group'
    );

    // Fire consumer_group_rebalanced webhooks (async, best-effort).
    webhookManager.triggerEvent(groupId, 'consumer_group_rebalanced', {
      group_id: groupId,
      consumer_id: consumerId,
      action: 'join',
    }).catch(() => {});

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
      offsetStore: this.dcOffsetStore,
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
    this.metrics.incrementConsumerGroupRebalance(groupId);

    logger.info({ group_id: groupId, consumer_id: consumerId }, 'Consumer left group');

    // Check if group is now empty and clean up
    const membership = group.current();
    // Update active-member gauge (0 if group will be dropped).
    this.metrics.setConsumerGroupActiveMembers(groupId, membership.members.length);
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
    await this.dcOffsetStore.commit(groupId, String(partition), offset);
    // Update committed-offset gauge keyed by (group, partition). Using partition
    // as the queue label keeps cardinality bounded (fixed partition count).
    this.metrics.setConsumerGroupCommittedOffset(groupId, String(partition), offset);
    logger.debug({ group_id: groupId, partition, offset }, 'Offset committed');
  }

  async fetchOffset(groupId: string, partition: number): Promise<number> {
    const committed = await this.dcOffsetStore.fetch(groupId, String(partition));
    return committed?.offset ?? 0;
  }

  async fetchOffsets(groupId: string): Promise<Map<number, number>> {
    const partitionIds = await this.dcOffsetStore.listPartitionsForGroup(groupId);
    const result = new Map<number, number>();

    for (const partitionId of partitionIds) {
      const committed = await this.dcOffsetStore.fetch(groupId, partitionId);
      if (committed) {
        result.set(parseInt(partitionId, 10), committed.offset);
      }
    }

    return result;
  }

  async shutdown(): Promise<void> {
    // Stop session timeout check interval
    await this.sessionTimeoutSweep.stop();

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

  /**
   * Explicitly pre-create a consumer group without any members. Idempotent:
   * if the group already exists it returns `false`; on fresh creation it
   * returns `true`.
   */
  ensureGroup(groupId: string, strategy: AssignmentStrategy = 'range'): boolean {
    if (this.groups.has(groupId)) {
      return false; // already exists
    }
    const group = this.createGroup(groupId, strategy);
    this.groups.set(groupId, group);
    this.heartbeatTracker.set(groupId, new Map());
    logger.info({ groupId, strategy }, 'Consumer group pre-created via ensureGroup');
    return true;
  }

  /**
   * Force-remove a consumer group regardless of current membership.
   * Drops the underlying distributed-core group (which evicts all members),
   * clears heartbeat tracking, and returns `true`. Returns `false` if the
   * group was not found.
   */
  async removeGroup(groupId: string): Promise<boolean> {
    const group = this.groups.get(groupId);
    if (!group) {
      return false;
    }
    await group.drop();
    this.groups.delete(groupId);
    this.heartbeatTracker.delete(groupId);
    logger.info({ groupId }, 'Consumer group force-removed via removeGroup');
    return true;
  }

  /**
   * Returns whether a consumer group currently exists in this manager.
   */
  hasGroup(groupId: string): boolean {
    return this.groups.has(groupId);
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

  /**
   * List all consumer groups managed by this manager.
   * Returns an array of group summaries including groupId, consumerCount, and assignments.
   */
  listGroups(): { groupId: string; consumerCount: number; assignments: PartitionAssignment[] }[] {
    const result: { groupId: string; consumerCount: number; assignments: PartitionAssignment[] }[] = [];

    for (const [groupId, group] of this.groups.entries()) {
      const membership = group.current();
      const assignments: PartitionAssignment[] = membership.assignment.map(
        ([memberId, partitions]: readonly [string, readonly string[]]) => ({
          consumer_id: memberId,
          partitions: partitions.map((p: string) => parseInt(p, 10)),
        })
      );

      result.push({
        groupId,
        consumerCount: membership.members.length,
        assignments,
      });
    }

    return result;
  }
}

export const consumerGroupManager = new ConsumerGroupManager();

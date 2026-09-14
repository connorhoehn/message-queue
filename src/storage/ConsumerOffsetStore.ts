// ConsumerOffsetStore — pluggable durable consumer-offset bookkeeping
// (MQ-Phase 6).
//
// =============================================================================
// Why this exists
// =============================================================================
// Wave-2 left consumer-group committed offsets in distributed-core's
// in-memory `InMemoryOffsetStore` — a process-local Map that vanishes on
// restart. With Wave 3 removing Raft and treating DDB as the single state
// of record, committed offsets must survive a worker restart so consumers
// can resume from the last commit instead of replaying everything from
// the queue head.
//
// This file ports the OffsetStore concept into MQ's own storage tree (the
// distributed-core interface is unchanged; we just wrap it so the durable
// variant doesn't need to live downstream). The MessageStore + LeaseStore
// + DlqStore + this all share the same activation flag
// (MESSAGE_QUEUE_STORE=ddb) for a one-knob switch from in-memory dev mode
// to fully durable.
//
// =============================================================================
// Schema (DdbConsumerOffsetStore — single-table, same `MESSAGE_QUEUE_TABLE`):
//
//   PK = "offset#<groupId>"
//   SK = "partition#<partitionId>"
//   Attrs:
//     group_id           (string)
//     partition          (string)
//     committed_offset   (number)
//     last_commit_ms     (number, epoch ms)
//
// PK prefix is `offset#` (distinct from `queue#` / `dlq#` / `redrive-log#`)
// so the rows partition cleanly from other Ddb*Store data. A single
// consumer group's partitions all land in the same DDB partition; scans
// for "all partitions in this group" are cheap PK queries.
//
// No TTL — committed offsets are intended to live as long as the consumer
// group does. (Group cleanup happens client-side; offsets can outlive a
// group rejoin and that's fine.)
//
// =============================================================================
// Phase-6 NON-GOALS:
//
//   - Fencing tokens / generation-stamped commits (distributed-core's
//     FencedOffsetStore exists but isn't wired here; current MQ generation
//     handling is informational, not enforcing).
//   - Cross-group offset queries (Phase-6 cardinalities are small).
//   - GSI by lastCommitMs (we don't yet need "find stale groups").
// =============================================================================

export interface ConsumerOffsetRecord {
  readonly groupId: string;
  readonly partition: string;
  readonly offset: number;
  readonly committedAtMs: number;
}

export interface ConsumerOffsetStore {
  init(): Promise<void>;
  shutdown(): Promise<void>;

  /**
   * Commit (write or overwrite) a partition offset for a consumer group.
   * Last-write-wins; callers are responsible for not racing themselves.
   */
  commit(groupId: string, partition: string, offset: number): Promise<void>;

  /**
   * Fetch a single (group, partition) offset. Returns null if no commit
   * has been recorded.
   */
  fetch(groupId: string, partition: string): Promise<ConsumerOffsetRecord | null>;

  /**
   * List all partition ids in a group that have at least one committed
   * offset.
   */
  listPartitionsForGroup(groupId: string): Promise<string[]>;

  /** Delete every offset for a group (used at group teardown). */
  clearGroup(groupId: string): Promise<void>;

  /**
   * List all group IDs that have at least one committed offset.
   * Used by admin surfaces (e.g. GET /consumer-groups) to discover
   * groups that have durable offset state.
   */
  listGroups(): Promise<ReadonlyArray<string>>;
}

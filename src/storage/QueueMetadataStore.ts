// QueueMetadataStore — pluggable durable queue metadata (MQ-Phase 6).
//
// =============================================================================
// Why this exists
// =============================================================================
// Wave-2 Phase-1 put queue **config** persistence inside the MessageStore
// (PK = "queue#<name>", SK = "config") because it was easier to colocate
// with message rows than carve a separate abstraction. With Wave 3 (Raft
// removed, all coordination state moved to DDB), the in-memory
// QueueService.queues Map is no longer authoritative — the DDB row is.
//
// This file lifts queue metadata into its own focused interface so:
//
//   1. Callers can manipulate queue metadata without needing a
//      MessageStore (e.g. an admin UI that wants to read all queue
//      configs without owning the message-storage lifecycle).
//   2. Future "queue metadata change" notifications (updateQueueAttributes,
//      config-version bumps, redrive_policy edits) have a focused API.
//   3. The schema is intentionally identical to the slot already used by
//      DdbMessageStore.putQueueConfig (PK = "queue#<name>", SK = "config")
//      so the DDB rows interoperate — DdbQueueMetadataStore writes the
//      same row format. This means switching MESSAGE_QUEUE_STORE=ddb
//      makes both stores see the same data, no migration required.
//
// =============================================================================
// Schema (DdbQueueMetadataStore — single-table, same `MESSAGE_QUEUE_TABLE`):
//
//   PK = "queue#<queueName>"
//   SK = "config"
//   Attrs:
//     queue_name            (string)
//     config                (JSON-serialized QueueConfiguration)
//     visibility_timeout_s  (number)  — denormalized for queries
//     retention_s           (number)
//     redrive_policy        (string?)  — JSON-serialized RedrivePolicy
//     created_at_ms         (number, epoch ms)
//     updated_at_ms         (number, epoch ms)
//
// The denormalized scalar fields make dashboard queries
// (`min visibility_timeout across all queues`) feasible without
// rehydrating the JSON. They're kept in sync with the embedded `config`
// JSON; writers MUST update both on every put.
//
// `created_at_ms` is set on first put; subsequent puts preserve it.
//
// =============================================================================
// Phase-6 NON-GOALS:
//
//   - GSI on queue creation time (Scan is fine at queue cardinalities < 1k).
//   - Strong cross-queue list ordering (Scan returns in shard-key order;
//     callers sort client-side if they care).
//   - Conditional updates / config-versioning (callers must read-modify-write
//     or rely on app-level locking). Phase 6 deliberately ships the simplest
//     working contract; richer semantics belong in a later milestone.
// =============================================================================

import type { QueueConfiguration } from '../types/index.js';

export interface QueueMetadataRecord {
  readonly queueName: string;
  readonly config: QueueConfiguration;
  readonly createdAtMs: number;
  readonly updatedAtMs: number;
}

export interface QueueMetadataStore {
  init(): Promise<void>;
  shutdown(): Promise<void>;

  /**
   * Persist queue metadata. Idempotent — a queue with the same name +
   * config either succeeds (no-op) or overwrites. On first put, sets
   * createdAtMs to Date.now(); on subsequent puts preserves the
   * existing createdAtMs and updates updatedAtMs.
   */
  put(config: QueueConfiguration): Promise<void>;

  /** Load metadata for a single queue. Returns null if absent. */
  get(queueName: string): Promise<QueueMetadataRecord | null>;

  /** List all known queue names. Used at boot for hydration. */
  listQueueNames(): Promise<string[]>;

  /** List all queue metadata rows (full records). */
  list(): Promise<QueueMetadataRecord[]>;

  /** Delete a queue's metadata row. Idempotent (no-op if missing). */
  delete(queueName: string): Promise<void>;
}

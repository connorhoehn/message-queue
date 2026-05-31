// QueueAuditLog — per-queue operation audit trail (P5 Phase 2).
//
// Records lightweight audit entries for significant queue operations:
// enqueue, dequeue, delete, and depth_exceeded. Writes are fire-and-
// forget: audit failures are warn-logged but NEVER propagate to callers
// so a backend outage cannot break queue operations.
//
// Schema (shared DDB table, pk prefix keeps audit rows partitioned):
//
//   pk  = "AUDIT#<queueId>"
//   sk  = "<ISO-timestamp>#<counter>"   (sortable, unique per process)
//   ttl = Unix epoch + 7 days           (DDB auto-cleanup)
//
// The in-memory store used by default is a bounded ring buffer; wire a
// DdbQueueAuditStore to survive restarts.

import logger from '../logger.js';
import { type MetricsPort, getDefaultMetricsPort } from './MetricsPort.js';

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

export type QueueAuditOperation =
  | 'enqueue'
  | 'dequeue'
  | 'delete'
  | 'expire'
  | 'dlq'
  | 'depth_exceeded';

export interface QueueAuditRecord {
  /** Partition key: "AUDIT#<queueId>" */
  pk: string;
  /** Sort key: "<ISO-timestamp>#<counter>" — lexicographically sortable newest-first when reversed. */
  sk: string;
  queueId: string;
  operation: QueueAuditOperation;
  messageId?: string;
  producerId?: string;
  consumerId?: string;
  /** Queue depth at the time of the operation (snapshot). */
  depth?: number;
  /** ISO-8601 UTC timestamp. */
  timestamp: string;
  /** Unix epoch seconds + 7 days — DDB TTL attribute for auto-cleanup. */
  ttl: number;
}

export type QueueAuditInput = Omit<QueueAuditRecord, 'pk' | 'sk' | 'ttl'>;

// ---------------------------------------------------------------------------
// Store interface — allows swapping in-memory for DDB in tests / prod.
// ---------------------------------------------------------------------------

export interface QueueAuditStore {
  append(record: QueueAuditRecord): Promise<void>;
  /**
   * Return up to `limit` records for `queueId`, sorted newest-first.
   * If `before` is supplied (ISO timestamp), only return records with
   * a timestamp strictly before that value.
   */
  list(
    queueId: string,
    opts?: { limit?: number; before?: string },
  ): Promise<QueueAuditRecord[]>;
  /** Test-only: drop all rows. */
  clear(): Promise<void>;
}

// ---------------------------------------------------------------------------
// In-memory store — default backing; bounded ring to prevent OOM.
// ---------------------------------------------------------------------------

const DEFAULT_MAX_ENTRIES = 10_000;
const AUDIT_TTL_SECONDS = 7 * 24 * 60 * 60; // 7 days

export class InMemoryQueueAuditStore implements QueueAuditStore {
  /** Per-queue rings, newest-at-tail. */
  private readonly rings: Map<string, QueueAuditRecord[]> = new Map();
  private readonly maxEntries: number;

  constructor(opts: { maxEntries?: number } = {}) {
    this.maxEntries = opts.maxEntries ?? DEFAULT_MAX_ENTRIES;
  }

  async append(record: QueueAuditRecord): Promise<void> {
    let ring = this.rings.get(record.queueId);
    if (!ring) {
      ring = [];
      this.rings.set(record.queueId, ring);
    }
    ring.push(record);
    if (ring.length > this.maxEntries) {
      // Drop oldest (head).
      ring.splice(0, ring.length - this.maxEntries);
    }
  }

  async list(
    queueId: string,
    opts: { limit?: number; before?: string } = {},
  ): Promise<QueueAuditRecord[]> {
    const ring = this.rings.get(queueId) ?? [];
    const limit = Math.max(1, Math.min(1000, opts.limit ?? 50));
    // Newest-first slice.
    let rows = [...ring].reverse();
    if (opts.before) {
      rows = rows.filter((r) => r.timestamp < opts.before!);
    }
    return rows.slice(0, limit);
  }

  async clear(): Promise<void> {
    this.rings.clear();
  }
}

// ---------------------------------------------------------------------------
// QueueAuditLog — the thin service wrapper used by QueueService.
// ---------------------------------------------------------------------------

/** Monotonic counter so two entries in the same millisecond get distinct SKs. */
let _counter = 0;

function buildRecord(
  input: QueueAuditInput,
): QueueAuditRecord {
  const ts = input.timestamp;
  const sk = `${ts}#${String(_counter++).padStart(8, '0')}`;
  const nowMs = Date.parse(ts);
  const ttl = Math.floor((Number.isFinite(nowMs) ? nowMs : Date.now()) / 1000) + AUDIT_TTL_SECONDS;
  return {
    pk: `AUDIT#${input.queueId}`,
    sk,
    ttl,
    ...input,
  };
}

export interface QueueAuditLogOptions {
  store?: QueueAuditStore;
  /**
   * Metrics port for audit-entry / audit-failure counter bumps. Defaults
   * to whatever `setDefaultMetricsPort` has been wired with at the
   * application boundary (see `src/services/MetricsPort.ts`). Tests can
   * pass a fake to assert on the bump.
   */
  metrics?: MetricsPort;
}

export class QueueAuditLog {
  private readonly store: QueueAuditStore;
  private readonly explicitMetrics?: MetricsPort;

  constructor(opts: QueueAuditLogOptions = {}) {
    this.store = opts.store ?? new InMemoryQueueAuditStore();
    this.explicitMetrics = opts.metrics;
  }

  // Lazy resolution so the module-level `queueAuditLog` singleton picks
  // up whichever port the application boundary wires via
  // `setDefaultMetricsPort` after this file is loaded.
  private get metrics(): MetricsPort {
    return this.explicitMetrics ?? getDefaultMetricsPort();
  }

  /**
   * Fire-and-forget append. The caller MUST NOT await this method in
   * the hot path — audit latency must never inflate queue operation
   * latency. Errors are warn-logged only.
   */
  append(input: QueueAuditInput): void {
    const record = buildRecord({ ...input, timestamp: input.timestamp ?? new Date().toISOString() });
    void this.store.append(record)
      .then(() => {
        this.metrics.incrementAuditEntries(input.operation, 'queue');
      })
      .catch((err) => {
        this.metrics.incrementAuditFailures(input.operation, 'store_error');
        logger.warn({ err, queueId: input.queueId, operation: input.operation }, 'audit write failed');
      });
  }

  /**
   * Query audit records for a queue, newest-first.
   * Safe to await — this is the read path, not the hot enqueue path.
   */
  async list(
    queueId: string,
    opts: { limit?: number; before?: string } = {},
  ): Promise<QueueAuditRecord[]> {
    return this.store.list(queueId, opts);
  }

  /** Test-only: wait for any pending fire-and-forget writes, then clear. */
  async flush(): Promise<void> {
    // One microtask yield is sufficient for the void-promise chain.
    await Promise.resolve();
  }

  async clear(): Promise<void> {
    await this.store.clear();
  }
}

// Module-level singleton — default in-memory until a durable store is wired.
export const queueAuditLog = new QueueAuditLog();

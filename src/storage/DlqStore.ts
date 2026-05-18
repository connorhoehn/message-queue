// DlqStore — pluggable durable DLQ + redrive-audit persistence (MQ-Phase 3).
//
// =============================================================================
// Why this exists
// =============================================================================
// Phase 1+2 made messages + leases durable. DLQ rows, by contrast, still
// flow through `InMemoryDeadLetterQueue` from distributed-core plus a
// hot-path "redrive moves a message between two normal queues via
// receive+send+delete" loop in `QueueService.redriveMessages()`. That
// path has two problems:
//
//   1. The DLQ row IS the failure record. If the source queue's redrive
//      policy fires, the message hops to a dlq queue (durable bodies via
//      Phase 1) but the *failure context* (when, why, after how many
//      attempts) lives only in the in-memory `InMemoryDeadLetterQueue`
//      and is lost across a restart. Today the DLQ queue's body is the
//      original payload — operators have no first-class structured
//      record of WHY it ended up there.
//
//   2. Redrive has no operator audit log. A redrive that moves 10,000
//      stuck messages back to the source is a load-bearing recovery
//      action; today there is no durable record of who ran it, when,
//      with what filters, or how many were redriven.
//
// Phase 3 introduces a `DlqStore` with two responsibilities:
//
//   A. Durably record every message that lands in a DLQ, with the
//      failure context (error, attempts, deadAt). The DLQ "queue" body
//      stays in the MessageStore so existing consumers that poll the
//      DLQ as a normal queue still work — the DlqStore row is a SECOND
//      copy keyed for observability + redrive-with-filter.
//
//   B. Record a redrive-audit row every time `POST /queues/:name/redrive`
//      runs: actor (best-effort from auth context), source/target, count
//      requested, count actually redriven, filter (min_age), ts.
//
// =============================================================================
// Schema (DdbDlqStore — single-table, shared `MESSAGE_QUEUE_TABLE`):
//
//   --- DLQ rows ---
//   PK = "dlq#<queueName>"
//   SK = "dlq#<deadAtMs (16-char zero-padded)>#<messageId>"
//   Attrs:
//     messageId        (string)  — original envelope id
//     queueName        (string)  — DLQ queue name (where the body now lives)
//     sourceQueue      (string)  — queue the message died in
//     payload          (string)  — JSON-serialized original envelope body
//     error            (string)  — last error / DLQ reason
//     attempts         (number)  — receive-count at death
//     deadAtMs         (number)  — epoch ms when DLQ landed
//     ttl              (number)  — epoch SECONDS (30 days default)
//
//   --- Redrive audit rows ---
//   PK = "redrive-log#<sourceQueue>"
//   SK = "<auditAtMs (16-char zero-padded)>#<auditId>"
//   Attrs:
//     auditId          (string)  — UUID
//     sourceQueue      (string)
//     targetQueue      (string)
//     actor            (string)  — best-effort caller identifier
//     requestedMax     (number)
//     redrivenCount    (number)
//     minAgeSeconds    (number, optional)
//     auditAtMs        (number)
//     ttl              (number)  — epoch SECONDS (365 days for audit)
//
// PK prefixes `dlq#` and `redrive-log#` are distinct from `queue#` so
// these rows coexist with Phase 1 message rows without filter conflicts.
//
// =============================================================================
// Phase-3 NON-GOALS:
//
//   - GSI for "list every DLQ across all queues" — caller passes a queue
//     name. Add a cross-queue scan endpoint later if/when ops needs it.
//   - Redrive in batches across DDB transactions — current redrive is
//     receive+send+delete N times; durability handled by Phase 1+2.
//     Future: read DLQ rows directly + re-enqueue, skipping the round-
//     trip through the DLQ queue's pending list.
// =============================================================================

export interface DlqRecord {
  readonly messageId: string;
  readonly queueName: string;       // DLQ queue body lives here
  readonly sourceQueue: string;     // origin queue
  readonly payload: string;         // serialized envelope
  readonly error: string;
  readonly attempts: number;
  readonly deadAtMs: number;
  /**
   * P4.3 — origin event-catalog declaration when the producer supplied
   * `event_name` / `schema_version` on send. Lets the catalog's DLQ
   * browser render the schema next to the payload. Absent for messages
   * sent without catalog context.
   */
  readonly eventDeclaration?: {
    readonly name: string;
    readonly version?: number;
  };
}

export interface RedriveAuditRecord {
  readonly auditId: string;
  readonly sourceQueue: string;
  readonly targetQueue: string;
  readonly actor: string;
  readonly requestedMax: number;
  readonly redrivenCount: number;
  readonly minAgeSeconds?: number;
  readonly auditAtMs: number;
  /**
   * Phase 4.4 replay protection. When present, a future redrive call
   * against `sourceQueue` carrying the same `idempotency_key` will
   * short-circuit and return this audit row instead of running.
   */
  readonly idempotencyKey?: string;
}

export interface DlqListOptions {
  /** Skip rows with deadAtMs > (now - minAgeSeconds*1000). Default 0. */
  minAgeSeconds?: number;
  /** Cap list size. Default 100. */
  limit?: number;
}

export interface DlqStore {
  init(): Promise<void>;
  shutdown(): Promise<void>;

  /** Persist a DLQ record. */
  putDlqRecord(record: DlqRecord): Promise<void>;

  /**
   * List DLQ records for a given DLQ queue, newest-first. The
   * `minAgeSeconds` filter excludes rows that are too fresh — used by
   * redrive to avoid replaying still-failing messages.
   */
  listDlqRecords(queueName: string, opts?: DlqListOptions): Promise<DlqRecord[]>;

  /** Remove a single DLQ record (called after successful redrive). */
  deleteDlqRecord(queueName: string, messageId: string, deadAtMs: number): Promise<void>;

  /** Remove every DLQ record for the queue (used by deleteQueue). */
  clearDlqRecords(queueName: string): Promise<void>;

  /** Persist a redrive audit entry. */
  putAuditRecord(record: RedriveAuditRecord): Promise<void>;

  /** List recent audit entries for a source queue, newest-first. */
  listAuditRecords(sourceQueue: string, limit?: number): Promise<RedriveAuditRecord[]>;
}

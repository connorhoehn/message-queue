// P5.4 — pluggable audit-log persistence.
//
// AuditLog (src/services/AuditLog.ts) was previously an in-memory ring
// buffer with no durable backing. With this interface a future
// DdbAuditStore can survive process restarts. Schema mirrors the
// DlqStore pattern for consistency:
//
//   PK = "audit#"  (single-partition log; small volume — admin ops)
//   SK = "<timestampMs zero-padded>#<sequence>"
//   ttl = SECONDS (default 365 days; ops decisions need long history)
//
// Producers call `put`; consumers call `list` (newest-first, paginated).
// `clear` is for test hygiene.

export interface AuditEntry {
  readonly timestamp: string;       // ISO 8601 UTC
  readonly client_id: string;       // Who initiated (best-effort)
  readonly operation: string;       // e.g. "quota:set", "quota:clear"
  readonly target_resource: string; // e.g. "client-id=client-A"
  readonly old_value?: unknown;
  readonly new_value?: unknown;
}

export interface AuditListOptions {
  /** Max rows to return. Default 100, max 1000. */
  limit?: number;
  /** Skip this many newest rows (for paging). Default 0. */
  offset?: number;
}

export interface AuditStore {
  init(): Promise<void>;
  shutdown(): Promise<void>;
  /** Append a row. Producer-side hot path; must not throw on durability failure. */
  put(entry: AuditEntry): Promise<void>;
  /** Read most recent rows (newest first). */
  list(opts?: AuditListOptions): Promise<AuditEntry[]>;
  /** Total row count (approximate for DDB-backed stores). */
  count(): Promise<number>;
  /** Test-only: drop all rows. */
  clear(): Promise<void>;
}

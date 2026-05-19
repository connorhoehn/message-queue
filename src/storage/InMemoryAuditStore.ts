// InMemoryAuditStore — default backing for `AuditLog` when no durable
// store is configured. Mirrors the in-memory DLQ store: no external
// dependencies, zero-cost when audit isn't load-bearing.
//
// Entries are kept in insertion order; newest-first is computed on
// read. A configurable `maxEntries` ring prevents unbounded growth in
// long-running single-process deployments.

import type { AuditEntry, AuditListOptions, AuditStore } from './AuditStore.js';

export interface InMemoryAuditStoreOptions {
  maxEntries?: number;
}

export class InMemoryAuditStore implements AuditStore {
  private entries: AuditEntry[] = [];
  private readonly maxEntries: number;

  constructor(opts: InMemoryAuditStoreOptions = {}) {
    this.maxEntries = opts.maxEntries ?? 10_000;
  }

  async init(): Promise<void> {
    // no-op
  }

  async shutdown(): Promise<void> {
    this.entries = [];
  }

  async put(entry: AuditEntry): Promise<void> {
    this.entries.push(entry);
    if (this.entries.length > this.maxEntries) {
      this.entries = this.entries.slice(-this.maxEntries);
    }
  }

  async list(opts: AuditListOptions = {}): Promise<AuditEntry[]> {
    const limit = Math.max(1, Math.min(1000, opts.limit ?? 100));
    const offset = Math.max(0, opts.offset ?? 0);
    // Newest-first.
    const reversed = [...this.entries].reverse();
    return reversed.slice(offset, offset + limit);
  }

  async count(): Promise<number> {
    return this.entries.length;
  }

  async clear(): Promise<void> {
    this.entries = [];
  }
}

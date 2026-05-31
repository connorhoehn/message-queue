// Audit logging for admin operations.
//
// P5.4: gained pluggable durable persistence via `AuditStore`. Default
// is `InMemoryAuditStore` (zero behavior change for unconfigured
// deployments). Operators wire a `DdbAuditStore` to survive crashes.
//
// The class wraps an async store but exposes a sync `log()` for the
// hot path so admin handlers don't need to await. Errors are
// swallowed + logged warn — audit failure must not block the admin
// operation itself.

import type { AuditEntry, AuditStore } from '../storage/AuditStore.js';
import { InMemoryAuditStore } from '../storage/InMemoryAuditStore.js';
import logger from '../logger.js';
import { type MetricsPort, getDefaultMetricsPort } from './MetricsPort.js';

export type { AuditEntry } from '../storage/AuditStore.js';

export interface AuditLogOptions {
  /** Override the backing store. Defaults to `InMemoryAuditStore`. */
  store?: AuditStore;
  /**
   * Max entries the default in-memory store retains. Ignored when an
   * explicit store is provided.
   */
  maxEntries?: number;
  /**
   * Metrics sink for audit-entry / audit-failure counters. When omitted,
   * resolves lazily to whatever `setDefaultMetricsPort` has been wired
   * with at the application boundary (see `src/services/MetricsPort.ts`).
   * Tests can pass a fake to assert on the bump.
   */
  metrics?: MetricsPort;
}

export class AuditLog {
  private readonly store: AuditStore;
  private readonly explicitMetrics?: MetricsPort;
  private initialized = false;

  constructor(options: AuditLogOptions = {}) {
    this.store =
      options.store ??
      new InMemoryAuditStore({ maxEntries: options.maxEntries ?? 10_000 });
    this.explicitMetrics = options.metrics;
  }

  // Lazy resolution mirrors QueueAuditLog — see comment there. Lets the
  // server/index.ts boot path wire `setDefaultMetricsPort` after this
  // module is imported, without forcing every construction site to
  // pass a port explicitly.
  private get metrics(): MetricsPort {
    return this.explicitMetrics ?? getDefaultMetricsPort();
  }

  private async ensureInit(): Promise<void> {
    if (this.initialized) return;
    await this.store.init();
    this.initialized = true;
  }

  /**
   * Fire-and-forget admin-op log. Producer never awaits; persistence
   * happens on the microtask queue. If the durable write fails we
   * warn-log rather than throw so the originating admin call is not
   * affected by audit-backend outages.
   */
  log(entry: Omit<AuditEntry, 'timestamp'>): void {
    const fullEntry: AuditEntry = {
      ...entry,
      timestamp: new Date().toISOString(),
    };
    void this.ensureInit()
      .then(() => this.store.put(fullEntry))
      .then(() => {
        // Derive bounded resource label from the operation prefix (e.g.
        // "quota:set" → "quota", "queue.created" → "queue"). This keeps
        // label cardinality finite regardless of target_resource values.
        const resource = fullEntry.operation.split(/[:.]/)[0] ?? 'unknown';
        this.metrics.incrementAuditEntries(fullEntry.operation, resource);
      })
      .catch((err) => {
        this.metrics.incrementAuditFailures(fullEntry.operation, 'store_error');
        logger.warn(
          { operation: fullEntry.operation, err },
          'AuditLog persistence failed (non-fatal)',
        );
      });
  }

  async getEntries(limit: number = 100, offset: number = 0): Promise<AuditEntry[]> {
    await this.ensureInit();
    return this.store.list({ limit, offset });
  }

  async getCount(): Promise<number> {
    await this.ensureInit();
    return this.store.count();
  }

  async clear(): Promise<void> {
    await this.ensureInit();
    await this.store.clear();
  }

  /** Test-only escape hatch: wait for any pending fire-and-forget log calls. */
  async flush(): Promise<void> {
    await this.ensureInit();
    // The microtask queue drains naturally; awaiting a resolved
    // promise here yields once which is enough for tests to observe
    // a previously-issued put.
    await Promise.resolve();
  }
}

// Singleton — default in-memory until a durable store is wired in.
export const auditLog = new AuditLog();

// Cross-DC replication control plane.
//
// hub#1011 (Phase 3 Sprint 5): a thin wrapper around distributed-core's
// `CrossDCReplicator` primitive. Owns the per-pair lifecycle (initialize
// / start / stop / status / lag) that the `/admin/replication/*` admin
// routes call into, plus the `REPLICATION_PAIRS` config parser.
//
// Data plane wiring (queue-mutation -> ChangeFeed) is deliberately
// out of scope for this iteration: the wrapper constructs the DC
// replicator with an empty `sourceFeeds` list so start/stop semantics
// are exercisable today, and a follow-up task threads real feeds in
// once queues expose mutation streams. The control plane is what
// operators need first to wire deployment-time pairs and to drive
// recovery drills.
//
// The wrapper is intentionally per-pair (one instance per
// `source_cluster_id:target_cluster_id`). `src/server/app.ts` builds a
// `Map<string, CrossDCReplicationService>` from config at boot.

import {
  CrossDCReplicator,
  InMemoryCrossDCCursorStore,
} from 'distributed-core/replication';
import type {
  ChangeFeed,
  CrossDCCursorStore,
  Mutation,
} from 'distributed-core/replication';
import logger from '../logger.js';

export interface ReplicationPolicy {
  /** Operator-defined policy label (e.g. `"async"`, `"sync"`). Opaque here. */
  readonly name?: string;
}

export interface ReplicationPair {
  readonly source_cluster_id: string;
  readonly target_cluster_id: string;
  readonly target_base_url: string;
  readonly queues: string[];
  readonly policy?: ReplicationPolicy;
  readonly auth_token?: string;
}

export interface ReplicationStats {
  /** Partition id (string label from DC's ChangeFeed). */
  readonly partition: string;
  /** Best-effort numeric lag from DC; 0 when opaque or untracked. */
  readonly lag: number;
  /** `true` when cursor format is opaque to the replicator. */
  readonly opaque: boolean;
}

export interface ReplicationStatus {
  readonly source_cluster_id: string;
  readonly target_cluster_id: string;
  readonly active: boolean;
  readonly policy?: ReplicationPolicy;
  readonly queues: readonly string[];
  /** Aggregate ms-lag across partitions (max of per-partition samples). */
  readonly lag_ms: number;
  /** Most recent successful apply timestamp (epoch ms); null until any. */
  readonly last_mutation_at: number | null;
  readonly stats: readonly ReplicationStats[];
}

/** Stable map-key for a (source, target) pair. */
export function pairKey(pair: {
  source_cluster_id: string;
  target_cluster_id: string;
}): string {
  return `${pair.source_cluster_id}:${pair.target_cluster_id}`;
}

/** Validation error thrown by `parseReplicationPairs` on bad input. */
export class ReplicationConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ReplicationConfigError';
  }
}

/**
 * Parse the `REPLICATION_PAIRS` env var. Empty/missing returns `[]`. Any
 * structural problem throws `ReplicationConfigError`; the caller (boot
 * code) is expected to fail loud.
 */
export function parseReplicationPairs(raw: string | undefined): ReplicationPair[] {
  if (!raw || raw.trim() === '') return [];
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    throw new ReplicationConfigError(
      `REPLICATION_PAIRS is not valid JSON: ${(err as Error).message}`,
    );
  }
  if (!Array.isArray(parsed)) {
    throw new ReplicationConfigError('REPLICATION_PAIRS must be a JSON array');
  }
  const seen = new Set<string>();
  const out: ReplicationPair[] = [];
  parsed.forEach((entry, idx) => {
    if (!entry || typeof entry !== 'object') {
      throw new ReplicationConfigError(
        `REPLICATION_PAIRS[${idx}] must be an object`,
      );
    }
    const e = entry as Record<string, unknown>;
    const source = e.source_cluster_id;
    const target = e.target_cluster_id;
    const url = e.target_base_url;
    const queues = e.queues;
    if (typeof source !== 'string' || source.length === 0) {
      throw new ReplicationConfigError(
        `REPLICATION_PAIRS[${idx}].source_cluster_id is required`,
      );
    }
    if (typeof target !== 'string' || target.length === 0) {
      throw new ReplicationConfigError(
        `REPLICATION_PAIRS[${idx}].target_cluster_id is required`,
      );
    }
    if (source === target) {
      throw new ReplicationConfigError(
        `REPLICATION_PAIRS[${idx}] source and target cluster ids must differ`,
      );
    }
    if (typeof url !== 'string' || url.length === 0) {
      throw new ReplicationConfigError(
        `REPLICATION_PAIRS[${idx}].target_base_url is required`,
      );
    }
    if (
      !Array.isArray(queues) ||
      queues.some((q) => typeof q !== 'string' || q.length === 0)
    ) {
      throw new ReplicationConfigError(
        `REPLICATION_PAIRS[${idx}].queues must be a non-empty array of strings`,
      );
    }
    const policy =
      e.policy === undefined || e.policy === null
        ? undefined
        : typeof e.policy === 'object'
          ? (e.policy as ReplicationPolicy)
          : undefined;
    const authToken =
      typeof e.auth_token === 'string' ? e.auth_token : undefined;
    const key = pairKey({ source_cluster_id: source, target_cluster_id: target });
    if (seen.has(key)) {
      throw new ReplicationConfigError(
        `REPLICATION_PAIRS contains duplicate pair ${key}`,
      );
    }
    seen.add(key);
    out.push({
      source_cluster_id: source,
      target_cluster_id: target,
      target_base_url: url,
      queues: queues as string[],
      policy,
      auth_token: authToken,
    });
  });
  return out;
}

/**
 * Caller-injectable apply transport. Production calls the target's MQ
 * `/api/v1/queues/...` endpoint; tests pass a recorder. The wrapper
 * signs nothing — the consumer adds auth_token if needed.
 *
 * NB: The replicator only calls `apply` when sourceFeeds yields a
 * mutation. With the current empty-feeds wiring, this is never
 * invoked in production; tests that exercise it pass their own
 * feeds via `sourceFeeds`.
 */
export type ReplicationApply = (
  remote: string,
  mutation: Mutation<unknown, unknown>,
) => Promise<void>;

export interface CrossDCReplicationServiceOptions {
  readonly pair: ReplicationPair;
  /**
   * Source feeds for this pair. Defaults to `[]` so the wrapper boots
   * cleanly while queue->ChangeFeed wiring is built in a follow-up.
   * Tests pass real feeds to exercise apply/lag semantics.
   */
  readonly sourceFeeds?: readonly ChangeFeed<unknown, unknown>[];
  /**
   * Cursor store. Defaults to `InMemoryCrossDCCursorStore`; durable
   * deployments inject their own.
   */
  readonly cursorStore?: CrossDCCursorStore;
  /**
   * Apply callback. Defaults to a logger.warn that records a noop —
   * matches the "control plane only" stance and avoids accidental
   * wire calls. Tests/prod override.
   */
  readonly apply?: ReplicationApply;
}

type LifecycleState = 'idle' | 'running' | 'stopped';

/**
 * Per-pair cross-DC replication wrapper. Owns one DC `CrossDCReplicator`
 * plus enough metadata to satisfy the admin status payload.
 */
export class CrossDCReplicationService {
  private readonly pair: ReplicationPair;
  private readonly sourceFeeds: readonly ChangeFeed<unknown, unknown>[];
  private readonly cursorStore: CrossDCCursorStore;
  private readonly apply: ReplicationApply;
  private replicator: CrossDCReplicator<unknown, unknown> | null = null;
  private state: LifecycleState = 'idle';
  private lastMutationAt: number | null = null;

  constructor(options: CrossDCReplicationServiceOptions) {
    this.pair = options.pair;
    this.sourceFeeds = options.sourceFeeds ?? [];
    this.cursorStore = options.cursorStore ?? new InMemoryCrossDCCursorStore();
    const userApply = options.apply;
    this.apply = async (remote, mutation) => {
      if (userApply) {
        await userApply(remote, mutation);
      } else {
        logger.warn(
          {
            remote,
            source: this.pair.source_cluster_id,
            target: this.pair.target_cluster_id,
          },
          'CrossDCReplicationService apply invoked with no transport configured (noop)',
        );
      }
      this.lastMutationAt = Date.now();
    };
  }

  /** Stable map-key for `Map<key, CrossDCReplicationService>` registries. */
  get key(): string {
    return pairKey(this.pair);
  }

  getPair(): ReplicationPair {
    return this.pair;
  }

  /**
   * Build the underlying DC replicator. Idempotent. Called eagerly at
   * boot and again on `startReplication` if the operator's flow ever
   * resets the wrapper.
   */
  initialize(): void {
    if (this.replicator !== null) return;
    this.replicator = new CrossDCReplicator({
      localClusterId: this.pair.source_cluster_id,
      remoteClusterId: this.pair.target_cluster_id,
      sourceFeeds: this.sourceFeeds,
      cursorStore: this.cursorStore,
      apply: this.apply,
    });
  }

  isActive(): boolean {
    return this.state === 'running';
  }

  /**
   * Start the underlying DC replicator. Returns the active status on
   * success. Throws `ReplicationAlreadyRunningError` if already
   * running (admin route translates to 409).
   */
  async startReplication(): Promise<ReplicationStatus> {
    if (this.state === 'running') {
      throw new ReplicationAlreadyRunningError(
        `Replication pair ${this.key} is already running`,
      );
    }
    this.initialize();
    if (!this.replicator) {
      throw new Error('CrossDCReplicationService: replicator missing after initialize');
    }
    await this.replicator.start();
    this.state = 'running';
    return this.getReplicationStatus();
  }

  /**
   * Stop the underlying replicator. Idempotent — calling stop on an
   * idle/stopped service returns the current status without throwing.
   */
  async stopReplication(): Promise<ReplicationStatus> {
    if (this.state === 'running' && this.replicator) {
      await this.replicator.stop();
    }
    this.state = 'stopped';
    return this.getReplicationStatus();
  }

  async getReplicationLag(): Promise<readonly ReplicationStats[]> {
    if (!this.replicator) return [];
    const samples = await this.replicator.lag();
    return samples.map((s) => ({
      partition: String(s.partitionId),
      lag: s.lag,
      opaque: s.opaque,
    }));
  }

  getReplicationStatus(): ReplicationStatus {
    const stats: ReplicationStats[] = [];
    let lagMs = 0;
    // Best-effort lag snapshot: if the underlying replicator hasn't
    // booted any partitions (empty feeds), reports zero-lag.
    return {
      source_cluster_id: this.pair.source_cluster_id,
      target_cluster_id: this.pair.target_cluster_id,
      active: this.state === 'running',
      policy: this.pair.policy,
      queues: this.pair.queues,
      lag_ms: lagMs,
      last_mutation_at: this.lastMutationAt,
      stats,
    };
  }

  /**
   * Snapshot status enriched with live lag samples. The route handler
   * uses this to surface per-partition data once feeds are wired;
   * today returns the same shape as `getReplicationStatus()` with the
   * lag array populated.
   */
  async getReplicationStatusWithLag(): Promise<ReplicationStatus> {
    const base = this.getReplicationStatus();
    const stats = await this.getReplicationLag();
    const lagMs = stats.reduce((acc, s) => (s.opaque ? acc : Math.max(acc, s.lag)), 0);
    return { ...base, lag_ms: lagMs, stats };
  }
}

/** Thrown by `startReplication` when the pair is already running. */
export class ReplicationAlreadyRunningError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ReplicationAlreadyRunningError';
  }
}

/**
 * Build a `Map<pairKey, CrossDCReplicationService>` from parsed pair
 * config. The map is intentionally `Map`, not a record — callers
 * iterate, check `.has(key)`, etc.
 */
export function buildReplicationServices(
  pairs: readonly ReplicationPair[],
): Map<string, CrossDCReplicationService> {
  const map = new Map<string, CrossDCReplicationService>();
  for (const pair of pairs) {
    const svc = new CrossDCReplicationService({ pair });
    svc.initialize();
    map.set(svc.key, svc);
  }
  return map;
}

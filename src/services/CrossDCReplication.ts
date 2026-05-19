// Cross-datacenter replication for disaster recovery
//
// Uses distributed-core's CrossDCReplicator to stream queue mutations
// from a local cluster to a remote cluster. Requires a ChangeFeed per
// partition and an apply callback for the remote side.

import {
  CrossDCReplicator,
  InMemoryCrossDCCursorStore,
} from 'distributed-core/replication';
import type { CrossDCReplicatorOptions, ChangeFeed, Mutation } from 'distributed-core/replication';
import { retryWithBackoff } from 'distributed-core';
import logger from '../logger.js';
import type { QueueService } from './QueueService.js';

export interface ReplicationConfig {
  sourceClusterId: string;
  targetClusterId: string;
  /** Remote base URL for HTTP-based replication. Optional when applyFn is supplied. */
  targetBaseUrl?: string;
  policy: 'async' | 'semi-sync';
  replicationQueues: string[];
  authToken?: string;
  retryPolicy?: {
    maxRetries: number;
    initialBackoffMs: number;
    maxBackoffMs: number;
  };
  /**
   * Override the HTTP apply with a direct in-process callback.
   * Useful for testing and for future in-process shard replication.
   */
  applyFn?: (mutation: Mutation<string, unknown>) => Promise<void>;
  /**
   * Source change feeds to replicate from. Defaults to an empty array
   * (no-op replicator). Callers provide feeds when they want mutations
   * to flow through the CrossDCReplicator pipeline.
   */
  sourceFeeds?: readonly ChangeFeed<string, unknown>[];
}

export class CrossDCReplicationService {
  private replicator: CrossDCReplicator<string, unknown> | null = null;
  private config: ReplicationConfig | null = null;
  private started = false;
  private applySuccessCount = 0;
  private applyFailureCount = 0;
  private lagMs = 0;

  constructor(_queueService?: QueueService) {
    // QueueService may be needed for future enhancements (monitoring, feed setup)
  }

  async initialize(config: ReplicationConfig): Promise<void> {
    this.config = config;

    const cursorStore = new InMemoryCrossDCCursorStore();

    const applyCallback = config.applyFn
      ? async (_remoteClusterId: string, mutation: Mutation<string, unknown>) => {
          const applyStart = Date.now();
          await config.applyFn!(mutation);
          this.lagMs = Date.now() - (mutation.timestamp ?? applyStart);
          this.applySuccessCount++;
        }
      : async (remoteClusterId: string, mutation: Mutation<string, unknown>) => {
          const applyStart = Date.now();
          await this.applyMutationToRemote(remoteClusterId, mutation);
          this.lagMs = Date.now() - applyStart;
        };

    const options: CrossDCReplicatorOptions<string, unknown> = {
      localClusterId: config.sourceClusterId,
      remoteClusterId: config.targetClusterId,
      sourceFeeds: config.sourceFeeds ?? [],
      cursorStore,
      apply: applyCallback,
      initialBackoffMs: config.retryPolicy?.initialBackoffMs ?? 100,
      maxBackoffMs: config.retryPolicy?.maxBackoffMs ?? 10000,
    };

    this.replicator = new CrossDCReplicator(options);

    logger.info(
      {
        source: config.sourceClusterId,
        target: config.targetClusterId,
        policy: config.policy,
        target_url: config.targetBaseUrl,
      },
      'Cross-DC replication initialized'
    );
  }

  /**
   * Apply a mutation to the remote cluster via HTTP POST.
   * Implements retry with exponential backoff for transient failures.
   *
   * Uses DC v0.23 `retryWithBackoff`. Jitter migrated from one-sided
   * `[0, +10%]` to DC's symmetric `[-10%, +10%]` — semantic shift within
   * standard jitter design space; no test asserts the old shape.
   */
  private async applyMutationToRemote(remoteClusterId: string, mutation: unknown): Promise<void> {
    if (!this.config) {
      throw new Error('Replication not configured');
    }

    const maxRetries = this.config.retryPolicy?.maxRetries ?? 3;
    const initialBackoffMs = this.config.retryPolicy?.initialBackoffMs ?? 100;
    const maxBackoffMs = this.config.retryPolicy?.maxBackoffMs ?? 10000;

    try {
      await retryWithBackoff(
        async () => {
          await this.postMutationToRemote(mutation);
        },
        {
          maxAttempts: maxRetries,
          initialDelayMs: initialBackoffMs,
          maxDelayMs: maxBackoffMs,
          jitter: 0.1,
          shouldRetry: (error) => this.isRetryableError(error),
          onRetry: (error, attempt) => {
            this.applyFailureCount++;
            logger.warn(
              {
                remote_cluster: remoteClusterId,
                attempt,
                max_retries: maxRetries,
                retryable: true,
                error: error instanceof Error ? error.message : 'Unknown',
              },
              'Failed to apply mutation to remote cluster'
            );
          },
        }
      );
      this.applySuccessCount++;
      logger.debug(
        { remote_cluster: remoteClusterId },
        'Mutation applied to remote cluster'
      );
    } catch (error) {
      // Final attempt failed — increment failure count for the last attempt
      // (onRetry only fires on attempts that will be retried, not the final
      // throw), then log + rethrow with consistent wrapping.
      this.applyFailureCount++;
      const isRetryable = this.isRetryableError(error);
      logger.warn(
        {
          remote_cluster: remoteClusterId,
          max_retries: maxRetries,
          retryable: isRetryable,
          error: error instanceof Error ? error.message : 'Unknown',
        },
        'Failed to apply mutation to remote cluster'
      );
      throw new Error(
        `Failed to replicate mutation to ${remoteClusterId} after ${maxRetries} attempts: ${error instanceof Error ? error.message : 'Unknown'}`
      );
    }
  }

  /**
   * POST mutation to remote cluster's /api/v1/replicate endpoint.
   */
  private async postMutationToRemote(mutation: unknown): Promise<void> {
    if (!this.config) {
      throw new Error('Replication not configured');
    }

    const url = `${this.config.targetBaseUrl}/api/v1/replicate`;
    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
      'X-Source-Cluster': this.config.sourceClusterId,
    };

    if (this.config.authToken) {
      headers['Authorization'] = `Bearer ${this.config.authToken}`;
    }

    const response = await fetch(url, {
      method: 'POST',
      headers,
      body: JSON.stringify({
        cluster_id: this.config.sourceClusterId,
        mutation,
        timestamp: Date.now(),
      }),
      signal: AbortSignal.timeout(5000), // 5s timeout
    });

    if (!response.ok) {
      const errorText = await response.text().catch(() => 'Unknown error');
      throw new Error(`HTTP ${response.status}: ${errorText}`);
    }

    // Conflict resolution: last-write-wins based on timestamp
    // The remote endpoint should compare timestamps and accept newer mutations
    const result = (await response.json()) as { conflict?: boolean };
    if (result.conflict) {
      logger.info(
        { mutation, result },
        'Mutation conflict resolved via last-write-wins'
      );
    }
  }

  /**
   * Determine if an error is retryable (transient network/server error).
   */
  private isRetryableError(error: unknown): boolean {
    if (error instanceof Error) {
      const message = error.message.toLowerCase();
      // Network errors, timeouts, 5xx server errors are retryable
      if (
        message.includes('timeout') ||
        message.includes('econnrefused') ||
        message.includes('enotfound') ||
        message.includes('fetch failed') ||
        message.includes('http 5')
      ) {
        return true;
      }
      // 4xx client errors (except 429 rate limit) are not retryable
      if (message.includes('http 4') && !message.includes('http 429')) {
        return false;
      }
    }
    return true; // Default to retryable for unknown errors
  }

  async startReplication(): Promise<void> {
    if (!this.replicator || !this.config) {
      throw new Error('Replication not initialized');
    }

    await this.replicator.start();
    this.started = true;
    logger.info('Cross-DC replication started');
  }

  async stopReplication(): Promise<void> {
    if (this.replicator) {
      await this.replicator.stop();
      this.started = false;
      logger.info('Stopping cross-DC replication');
      this.replicator = null;
    }
  }

  /**
   * Get replication lag from the CrossDCReplicator.
   * Returns lag in seconds and pending mutations count.
   */
  async getReplicationLag(): Promise<{
    lagSeconds: number;
    pendingMutations: number;
    perPartition: Array<{ partitionId: string; lag: number; opaque: boolean }>;
  }> {
    if (!this.replicator || !this.started) {
      return {
        lagSeconds: 0,
        pendingMutations: 0,
        perPartition: [],
      };
    }

    try {
      const lagSamples = await this.replicator.lag();

      // Calculate total lag (sum across partitions)
      const totalLag = lagSamples.reduce((sum, sample) => sum + sample.lag, 0);

      // Approximate lag in seconds (assumes ~1 mutation/sec per partition)
      // This is a rough estimate; production would use timestamps
      const lagSeconds = totalLag / Math.max(lagSamples.length, 1);

      return {
        lagSeconds,
        pendingMutations: totalLag,
        perPartition: lagSamples.map((s) => ({
          partitionId: s.partitionId,
          lag: s.lag,
          opaque: s.opaque,
        })),
      };
    } catch (error) {
      logger.error(
        { error: error instanceof Error ? error.message : 'Unknown' },
        'Failed to fetch replication lag'
      );
      return {
        lagSeconds: 0,
        pendingMutations: 0,
        perPartition: [],
      };
    }
  }

  getReplicationStatus(): {
    active: boolean;
    sourceCluster: string | null;
    targetCluster: string | null;
    targetUrl: string | null;
    policy: string | null;
    queues: string[];
    lagMs: number;
    stats: {
      successCount: number;
      failureCount: number;
    };
  } {
    return {
      active: this.started,
      sourceCluster: this.config?.sourceClusterId ?? null,
      targetCluster: this.config?.targetClusterId ?? null,
      targetUrl: this.config?.targetBaseUrl ?? null,
      policy: this.config?.policy ?? null,
      queues: this.config?.replicationQueues ?? [],
      lagMs: this.lagMs,
      stats: {
        successCount: this.applySuccessCount,
        failureCount: this.applyFailureCount,
      },
    };
  }
}

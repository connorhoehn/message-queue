// Cross-datacenter replication for disaster recovery
//
// Uses distributed-core's CrossDCReplicator to stream queue mutations
// from a local cluster to a remote cluster. Requires a ChangeFeed per
// partition and an apply callback for the remote side.

import {
  CrossDCReplicator,
  InMemoryCrossDCCursorStore,
} from 'distributed-core';
import type { CrossDCReplicatorOptions } from 'distributed-core';
import logger from '../logger.js';
import type { QueueService } from './QueueService.js';

export interface ReplicationConfig {
  sourceClusterId: string;
  targetClusterId: string;
  targetClusterUrl: string; // e.g., "https://cluster-2.example.com"
  replicationSecret?: string; // Bearer token for authentication
  policy: 'async' | 'semi-sync';
  replicationQueues: string[];
  batchSize?: number; // Number of mutations to batch (default: 10)
  maxRetries?: number; // Max retry attempts (default: 3)
  initialBackoffMs?: number; // Initial backoff delay (default: 100ms)
  maxBackoffMs?: number; // Max backoff delay (default: 5000ms)
}

export class CrossDCReplicationService {
  private replicator: CrossDCReplicator<string, unknown> | null = null;
  private config: ReplicationConfig | null = null;
  private started = false;
  // queueService for future use: applying mutations to local queues
  private _queueService?: QueueService;
  private mutationBatch: Array<{ remote: string; mutation: unknown }> = [];
  private batchFlushTimer?: NodeJS.Timeout;

  constructor(queueService?: QueueService) {
    this._queueService = queueService;
  }

  async initialize(config: ReplicationConfig): Promise<void> {
    this.config = config;

    const cursorStore = new InMemoryCrossDCCursorStore();

    const options: CrossDCReplicatorOptions<string, unknown> = {
      localClusterId: config.sourceClusterId,
      remoteClusterId: config.targetClusterId,
      sourceFeeds: [],
      cursorStore,
      apply: async (remote, mutation) => {
        await this.applyRemoteMutation(remote, mutation);
      },
      initialBackoffMs: config.initialBackoffMs,
      maxBackoffMs: config.maxBackoffMs,
    };

    this.replicator = new CrossDCReplicator(options);

    logger.info(
      {
        source: config.sourceClusterId,
        target: config.targetClusterId,
        policy: config.policy,
        targetUrl: config.targetClusterUrl,
      },
      'Cross-DC replication initialized'
    );
  }

  private async applyRemoteMutation(remote: string, mutation: unknown): Promise<void> {
    if (!this.config) {
      throw new Error('Replication not initialized');
    }

    const batchSize = this.config.batchSize ?? 10;

    // Add to batch
    this.mutationBatch.push({ remote, mutation });

    // Flush if batch is full
    if (this.mutationBatch.length >= batchSize) {
      await this.flushBatch();
    } else {
      // Schedule batch flush after 100ms if not already scheduled
      if (!this.batchFlushTimer) {
        this.batchFlushTimer = setTimeout(() => {
          this.flushBatch().catch((err) => {
            logger.error({ err }, 'Failed to flush mutation batch');
          });
        }, 100);
      }
    }
  }

  private async flushBatch(): Promise<void> {
    if (this.batchFlushTimer) {
      clearTimeout(this.batchFlushTimer);
      this.batchFlushTimer = undefined;
    }

    if (this.mutationBatch.length === 0 || !this.config) {
      return;
    }

    const batch = [...this.mutationBatch];
    this.mutationBatch = [];

    const maxRetries = this.config.maxRetries ?? 3;
    const initialBackoffMs = this.config.initialBackoffMs ?? 100;
    const maxBackoffMs = this.config.maxBackoffMs ?? 5000;

    let attempt = 0;
    let lastError: Error | null = null;

    while (attempt <= maxRetries) {
      try {
        await this.sendBatchToRemote(batch);
        logger.debug(
          { batchSize: batch.length, targetCluster: this.config.targetClusterId },
          'Successfully replicated mutation batch'
        );
        return;
      } catch (err) {
        lastError = err instanceof Error ? err : new Error(String(err));
        attempt++;

        if (attempt <= maxRetries) {
          // Exponential backoff: 100ms, 200ms, 400ms, 800ms, ...
          const backoffMs = Math.min(initialBackoffMs * Math.pow(2, attempt - 1), maxBackoffMs);
          logger.warn(
            {
              err,
              attempt,
              maxRetries,
              backoffMs,
              batchSize: batch.length,
            },
            'Replication batch failed, retrying with backoff'
          );
          await this.sleep(backoffMs);
        }
      }
    }

    // All retries exhausted
    logger.error(
      {
        err: lastError,
        batchSize: batch.length,
        targetCluster: this.config.targetClusterId,
      },
      'Failed to replicate batch after all retries, mutations lost'
    );
    throw lastError;
  }

  private async sendBatchToRemote(
    batch: Array<{ remote: string; mutation: unknown }>
  ): Promise<void> {
    if (!this.config) {
      throw new Error('Replication not initialized');
    }

    const url = `${this.config.targetClusterUrl}/api/v1/replicate`;
    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
    };

    if (this.config.replicationSecret) {
      headers['Authorization'] = `Bearer ${this.config.replicationSecret}`;
    }

    const payload = {
      source_cluster_id: this.config.sourceClusterId,
      mutations: batch.map((item) => ({
        remote: item.remote,
        mutation: item.mutation,
      })),
    };

    const response = await fetch(url, {
      method: 'POST',
      headers,
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(10000), // 10s timeout
    });

    if (!response.ok) {
      const errorText = await response.text().catch(() => 'Unknown error');
      throw new Error(
        `Replication request failed: ${response.status} ${response.statusText} - ${errorText}`
      );
    }

    const result = (await response.json()) as { success: boolean; applied?: number };
    if (!result.success) {
      throw new Error(`Replication rejected by remote: ${JSON.stringify(result)}`);
    }
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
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
      // Flush any pending mutations before stopping
      await this.flushBatch();

      await this.replicator.stop();
      this.started = false;
      logger.info('Stopping cross-DC replication');
      this.replicator = null;
    }
  }

  getReplicationStatus(): {
    active: boolean;
    sourceCluster: string | null;
    targetCluster: string | null;
    policy: string | null;
    queues: string[];
  } {
    return {
      active: this.started,
      sourceCluster: this.config?.sourceClusterId ?? null,
      targetCluster: this.config?.targetClusterId ?? null,
      policy: this.config?.policy ?? null,
      queues: this.config?.replicationQueues ?? [],
    };
  }
}

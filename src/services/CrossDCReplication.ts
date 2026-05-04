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
  policy: 'async' | 'semi-sync';
  replicationQueues: string[];
}

export class CrossDCReplicationService {
  private replicator: CrossDCReplicator<string, unknown> | null = null;
  private config: ReplicationConfig | null = null;
  private started = false;
  private queueService?: QueueService;

  constructor(queueService?: QueueService) {
    this.queueService = queueService;
  }

  async initialize(config: ReplicationConfig): Promise<void> {
    this.config = config;

    const cursorStore = new InMemoryCrossDCCursorStore();

    const options: CrossDCReplicatorOptions<string, unknown> = {
      localClusterId: config.sourceClusterId,
      remoteClusterId: config.targetClusterId,
      sourceFeeds: [],
      cursorStore,
      apply: async (_remote, _mutation) => {
        // TODO: implement remote apply via HTTP/gRPC to target cluster
        logger.debug('Cross-DC apply called (not yet wired to remote)');
      },
    };

    this.replicator = new CrossDCReplicator(options);

    logger.info(
      {
        source: config.sourceClusterId,
        target: config.targetClusterId,
        policy: config.policy,
      },
      'Cross-DC replication initialized'
    );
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

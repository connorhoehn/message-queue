// ClusterManager — initializes and manages distributed-core cluster

import { Cluster, HashPlacement } from 'distributed-core';
import type { ClusterConfig } from '../config.js';
import logger from '../logger.js';
import { resolveSeedNodes, getPrimarySeed } from './DNSResolver.js';

export class ClusterManager {
  private cluster: Cluster | null = null;
  private config: ClusterConfig;

  constructor(config: ClusterConfig) {
    this.config = config;
  }

  async start(): Promise<void> {
    logger.info(
      {
        nodeId: this.config.nodeId,
        seedNodes: this.config.seedNodes,
        transport: this.config.clusterTransport,
      },
      'Creating cluster instance'
    );

    // Resolve seed nodes with exponential backoff (handles DNS delays on StatefulSet startup)
    const resolvedSeeds = await resolveSeedNodes(this.config.seedNodes, {
      maxRetries: 5,
      initialDelayMs: 500,
      maxDelayMs: 8000,
      backoffFactor: 2,
    });

    if (resolvedSeeds.length === 0 && this.config.seedNodes.length > 0) {
      throw new Error('Failed to resolve any seed nodes, cannot start cluster');
    }

    // Use pod-0 as primary seed for initial cluster formation
    const primarySeed = getPrimarySeed(resolvedSeeds);
    logger.info({ primarySeed, resolvedSeeds }, 'Using primary seed for cluster discovery');

    // Create Cluster with TCP/WebSocket transport for multi-node
    const transportType = this.config.clusterTransport === 'ws' ? 'websocket' : 'tcp';

    // Build TLS options if enabled
    const tlsOptions = this.config.tls?.enabled ? {
      cert: this.config.tls.cert,
      key: this.config.tls.key,
      ca: this.config.tls.ca,
      requestCert: true, // mTLS: require client certificates
      rejectUnauthorized: true, // Verify peer certificates
    } : undefined;

    this.cluster = await Cluster.create({
      nodeId: this.config.nodeId,
      topic: 'message-queue-cluster',
      transport: {
        type: transportType,
        seedNodes: resolvedSeeds,
        port: this.config.clusterBasePort,
        ...(tlsOptions && { tlsOptions }),
      },
      pubsub: {
        type: 'memory', // Use in-memory pubsub for now (TODO: Redis for prod)
      },
      registry: {
        type: 'raft', // Raft-backed entity registry
        raftConfig: {
          dataDir: this.config.raftDataDir,
          snapshotThreshold: this.config.raftSnapshotThreshold,
          maxBatchSize: 100,
          preVoteEnabled: true,
          leaseReadEnabled: false,
          maxClockDriftMs: 500,
          staleReadsAllowed: false,
          proposalTimeoutMs: 5000,
          timerConfig: {
            electionTimeoutMinMs: 1000,
            electionTimeoutMaxMs: 3000,
            heartbeatIntervalMs: 100,
          },
        },
      },
      placement: new HashPlacement(100), // 100 virtual nodes per physical node for balanced distribution
      logger: {
        debug: (obj: unknown, msg?: string) => logger.debug(obj, msg),
        info: (obj: unknown, msg?: string) => logger.info(obj, msg),
        warn: (obj: unknown, msg?: string) => logger.warn(obj, msg),
        error: (obj: unknown, msg?: string) => logger.error(obj, msg),
      },
    });

    // Start cluster (wires all subsystems)
    await this.cluster.start();

    // Subscribe to cluster events for structured logging
    this.subscribeToClusterEvents();

    logger.info({ nodeId: this.config.nodeId }, 'Cluster started successfully');
  }

  private subscribeToClusterEvents(): void {
    if (!this.cluster) return;

    // TODO: wire these events once ClusterManager exposes the event emitter
    // distributed-core's Cluster should emit: memberJoined, memberLeft, leaderChanged, partitionsRebalanced
    // For now, add the subscription scaffolding

    // Example structure (will be implemented once event API is available):
    // this.cluster.on('memberJoined', (event) => {
    //   logger.info({
    //     event_type: 'member_joined',
    //     node_id: this.config.nodeId,
    //     peer_id: event.peerId,
    //   }, 'Cluster member joined');
    // });

    // this.cluster.on('memberLeft', (event) => {
    //   logger.info({
    //     event_type: 'member_left',
    //     node_id: this.config.nodeId,
    //     peer_id: event.peerId,
    //   }, 'Cluster member left');
    // });

    // this.cluster.on('leaderChanged', (event) => {
    //   logger.info({
    //     event_type: 'leader_changed',
    //     node_id: this.config.nodeId,
    //     new_leader: event.newLeader,
    //     old_leader: event.oldLeader,
    //     term: event.term,
    //   }, 'Cluster leader changed');
    // });

    logger.debug({ nodeId: this.config.nodeId }, 'Cluster event subscriptions initialized');
  }

  async stop(): Promise<void> {
    if (!this.cluster) {
      logger.debug('Cluster not initialized, nothing to stop');
      return;
    }

    logger.info({ nodeId: this.config.nodeId }, 'Stopping cluster');

    try {
      await this.cluster.stop();
      logger.info('Cluster stopped gracefully');
    } catch (error) {
      logger.error(
        { error: error instanceof Error ? error.message : 'Unknown error' },
        'Error stopping cluster'
      );
    }

    this.cluster = null;
  }

  getCluster(): Cluster | null {
    return this.cluster;
  }

  isReady(): boolean {
    return this.cluster !== null;
  }
}

// Singleton instance (initialized in server/index.ts)
let clusterManager: ClusterManager | null = null;

export function initClusterManager(config: ClusterConfig): ClusterManager {
  if (clusterManager) {
    logger.warn({ nodeId: config.nodeId }, 'ClusterManager already initialized, returning existing instance');
    return clusterManager;
  }

  clusterManager = new ClusterManager(config);
  return clusterManager;
}

export function getClusterManager(): ClusterManager | null {
  return clusterManager;
}

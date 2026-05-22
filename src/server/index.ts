#!/usr/bin/env node
// Server entry point

import { assertRequiredInProd } from 'distributed-core';
import { loadConfig } from '../config.js';
import logger from '../logger.js';
import { QueueService } from '../services/QueueService.js';
import { RetentionSweeper } from '../services/RetentionSweeper.js';
import { WebSocketService } from '../services/WebSocketService.js';
import { initClusterManager } from '../services/ClusterManager.js';
import { consumerGroupManager } from '../services/ConsumerGroupManager.js';
import {
  createConsumerOffsetStore,
  createDlqStore,
  createLeaseStore,
  createMessageStore,
  createQueueMetadataStore,
  resolveMessageStoreKind,
} from '../storage/QueueStorageFactory.js';
import { createApp } from './app.js';

async function main() {
  const config = loadConfig();

  // Initialize cluster if enabled
  let clusterManager = null;
  if (config.cluster?.enabled) {
    logger.info('Cluster mode enabled, initializing ClusterManager');
    clusterManager = initClusterManager(config.cluster);
    await clusterManager.start();
    logger.info('ClusterManager started, waiting for cluster readiness');

    // Wait for cluster to be ready before accepting traffic
    if (!clusterManager.isReady()) {
      throw new Error('Cluster failed to initialize');
    }
  } else {
    logger.info('Cluster mode disabled, running in single-node mode');
  }

  // MQ-Phase 1/2/3/6: pluggable storage adapters (default memory;
  // MESSAGE_QUEUE_STORE=ddb activates the DDB-backed durability floor
  // for all stores together — payloads + leases + DLQ + queue metadata
  // + consumer offsets).
  //
  // assertRequiredInProd: when DDB mode is selected, gate on DynamoDB
  // being reachable before accepting traffic. In prod (NODE_ENV=production
  // or DDB_REQUIRED=true) a failed/missing DDB connection exits(1).
  // In dev/test it logs a warning and continues. The structured
  // "required: yes/no" banner makes the gate state greppable from boot logs.
  const storeKind = resolveMessageStoreKind();
  const messageStore = await createMessageStore();

  if (storeKind === 'ddb') {
    // Use the already-initialised message store as the ping target.
    // listQueueNames() is a lightweight Scan — cheapest available check.
    await assertRequiredInProd(
      { name: 'dynamodb', ping: () => messageStore.listQueueNames() },
      {
        requiredEnvVar: 'DDB_REQUIRED',
        logger,
        env: process.env,
        timeoutMs: 5000,
      },
    );
  }

  const leaseStore = await createLeaseStore();
  const dlqStore = await createDlqStore();
  const queueMetadataStore = await createQueueMetadataStore();
  const consumerOffsetStore = await createConsumerOffsetStore();

  const queueService = new QueueService({
    messageStore,
    leaseStore,
    dlqStore,
    queueMetadataStore,
  });
  await queueService.hydrateFromStore();

  // Phase 6: hot-swap the consumer-offset store onto the module-level
  // singleton so committed offsets land durably.
  consumerGroupManager.setConsumerOffsets(consumerOffsetStore);

  // Wire cluster facade to QueueService (peer handlers + ResourceRouter
  // forwarding). Wave 3: consumer-group coordination is single-node;
  // multi-node deployments rely on HashPlacement + HTTP forwarding to
  // pin a queue's consumer group to its owner.
  if (clusterManager) {
    const cluster = clusterManager.getCluster();
    if (cluster) {
      await queueService.setCluster(cluster);
      logger.info('Cluster wired to QueueService');
    }
  }

  // Start retention sweeper
  const retentionSweeper = new RetentionSweeper(queueService, 300); // 5 minutes
  retentionSweeper.start();

  const app = createApp(queueService, clusterManager);

  const server = app.listen(config.port, config.host, () => {
    logger.info(
      { host: config.host, port: config.port, clusterEnabled: !!clusterManager },
      'Message queue server started'
    );
  });

  // Initialize WebSocket service
  const wsService = new WebSocketService(server, queueService);

  process.on('SIGTERM', async () => {
    logger.info('SIGTERM received, shutting down gracefully');
    retentionSweeper.stop();
    wsService.close();
    server.close(async () => {
      await consumerGroupManager.shutdown();
      if (clusterManager) {
        await clusterManager.stop();
      }
      logger.info('Server closed');
      process.exit(0);
    });
  });

  process.on('SIGINT', async () => {
    logger.info('SIGINT received, shutting down gracefully');
    retentionSweeper.stop();
    wsService.close();
    server.close(async () => {
      await consumerGroupManager.shutdown();
      if (clusterManager) {
        await clusterManager.stop();
      }
      logger.info('Server closed');
      process.exit(0);
    });
  });
}

main().catch((err) => {
  logger.error({ err }, 'Failed to start server');
  process.exit(1);
});

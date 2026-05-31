#!/usr/bin/env node
// Server entry point

import { assertRequiredInProd } from 'distributed-core';
import { loadConfig } from '../config.js';
import logger from '../logger.js';
import { QueueService } from '../services/QueueService.js';
import { RetentionSweeper } from '../services/RetentionSweeper.js';
import { WebSocketService } from '../services/WebSocketService.js';
import { RedisFanoutAdapter } from '../messaging/RedisFanoutAdapter.js';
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
import { setDefaultMetricsPort } from '../services/MetricsPort.js';
import { metricsCollector } from '../api/metrics.js';

async function main() {
  const config = loadConfig();

  // Wire the services-layer metrics port to the api-layer collector.
  // Services never import from api/ directly — they read this port via
  // `getDefaultMetricsPort()`. See hub#1254.
  setDefaultMetricsPort(metricsCollector);

  logger.info('Running in single-node mode');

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

  // Start retention sweeper
  const retentionSweeper = new RetentionSweeper(queueService, 300); // 5 minutes
  retentionSweeper.start();

  const app = createApp(queueService);

  const server = app.listen(config.port, config.host, () => {
    logger.info(
      { host: config.host, port: config.port },
      'Message queue server started'
    );
  });

  // Phase 5.5 (hub#1015): optional Redis pub/sub for cross-pod WS
  // fan-out. Unset REDIS_URL ⇒ adapter stays null ⇒ in-process mode.
  const fanout = config.redisUrl
    ? new RedisFanoutAdapter({ url: config.redisUrl })
    : null;
  if (fanout) {
    logger.info({ redisUrl: config.redisUrl }, 'Redis fan-out adapter wired');
  }

  // Initialize WebSocket service
  const wsService = new WebSocketService(server, queueService, { fanout });

  const shutdown = async (signal: string) => {
    logger.info({ signal }, 'shutdown signal received, shutting down gracefully');
    retentionSweeper.stop();
    wsService.close();
    if (fanout) await fanout.close();
    server.close(async () => {
      await consumerGroupManager.shutdown();
      logger.info('Server closed');
      process.exit(0);
    });
  };

  process.on('SIGTERM', () => {
    void shutdown('SIGTERM');
  });

  process.on('SIGINT', () => {
    void shutdown('SIGINT');
  });
}

main().catch((err) => {
  logger.error({ err }, 'Failed to start server');
  process.exit(1);
});

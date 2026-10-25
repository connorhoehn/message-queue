#!/usr/bin/env node
// Server entry point

import { assertRequiredInProd } from 'distributed-core';
import { createShutdownManager, drainHttpServer } from '@connorhoehn/service-runtime';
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
} from '../storage/QueueStorageFactory.js';
import { createApp } from './app.js';
import { ServiceAuth } from '../api/serviceAuth.js';
import { setDefaultMetricsPort } from '../services/MetricsPort.js';
import { metricsCollector } from '../api/metrics.js';
import { assertQueueRuntime } from '../runtime/capabilities.js';

async function main() {
  // Reject impossible profiles before constructing clients, opening stores or listeners.
  const runtime = assertQueueRuntime();
  const config = loadConfig();
  const serviceAuth = new ServiceAuth();
  if (serviceAuth.unavailable) throw new Error('MQ service authentication requires a secret and caller allowlist');

  // Wire the services-layer metrics port to the api-layer collector.
  // Services never import from api/ directly — they read this port via
  // `getDefaultMetricsPort()`. See hub#1254.
  setDefaultMetricsPort(metricsCollector);

  logger.info({ runtime }, 'Queue runtime requirements satisfied');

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
  const storeKind = runtime.store;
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

  let draining = false;
  const app = createApp(queueService, {
    isDraining: () => draining,
    ...(storeKind === 'ddb' ? { checkReady: async () => {
      if (!messageStore.checkReady) throw new Error('Durable store has no readiness probe');
      await messageStore.checkReady();
    } } : {}),
  }, serviceAuth);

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
  const wsService = new WebSocketService(server, queueService, { fanout, serviceAuth,
    // Legacy per-queue ACL checks are HTTP-only. Do not permit a WS bypass.
    disabled: config.authEnabled });

  // Reuse the shared bounded lifecycle runner. Hooks run in reverse order:
  // stop admission, drain HTTP, then close queue runtimes and persistence.
  const shutdown = createShutdownManager({ logger });
  shutdown.register('storage', async () => {
    await Promise.all([messageStore, leaseStore, dlqStore, queueMetadataStore, consumerOffsetStore].map(store => store.shutdown()));
  });
  shutdown.register('queue runtimes', async () => {
    await queueService.shutdownAll(5000);
    await consumerGroupManager.shutdown();
    if (fanout) await fanout.close();
  });
  shutdown.register('http', () => drainHttpServer(server, 5000));
  shutdown.register('stop admission', () => {
    draining = true;
    retentionSweeper.stop();
    wsService.close();
  });
}

main().catch((err) => {
  logger.error({ err }, 'Failed to start server');
  process.exit(1);
});

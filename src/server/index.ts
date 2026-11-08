#!/usr/bin/env node
// Server entry point

import { announceInsecureDevMode, createShutdownManager, drainHttpServer } from '@connorhoehn/service-runtime';
import { loadConfig } from '../config.js';
import logger from '../logger.js';
import { RetentionSweeper } from '../services/RetentionSweeper.js';
import { WebSocketService } from '../services/WebSocketService.js';
import { RedisFanoutAdapter } from '../messaging/RedisFanoutAdapter.js';
import { consumerGroupManager } from '../services/ConsumerGroupManager.js';
import { createApp } from './app.js';
import { ServiceAuth } from '../api/serviceAuth.js';
import { setDefaultMetricsPort } from '../services/MetricsPort.js';
import { metricsCollector } from '../api/metrics.js';
import { assertQueueRuntime } from '../runtime/capabilities.js';
import { openQueueRuntime } from '../runtime/openQueueRuntime.js';

async function main() {
  // Reject impossible profiles before constructing clients, opening stores or listeners.
  const insecure = announceInsecureDevMode();
  const runtime = assertQueueRuntime();
  const config = loadConfig({ insecure });
  const serviceAuth = new ServiceAuth({ insecure });
  if (serviceAuth.unavailable) throw new Error('MQ service authentication requires a secret and caller allowlist');

  // Wire the services-layer metrics port to the api-layer collector.
  // Services never import from api/ directly — they read this port via
  // `getDefaultMetricsPort()`. See hub#1254.
  setDefaultMetricsPort(metricsCollector);

  logger.info({ runtime }, 'Queue runtime requirements satisfied');

  const storage = await openQueueRuntime(runtime.store);
  const { queueService } = storage;

  // Start retention sweeper
  const retentionSweeper = new RetentionSweeper(queueService, 300); // 5 minutes
  if (!storage.transactional) retentionSweeper.start();

  let draining = false;
  const app = createApp(queueService, {
    isDraining: () => draining,
    checkReady: storage.checkReady,
    insecure,
  }, serviceAuth);

  const server = app.listen(config.port, config.host, () => {
    logger.info(
      { host: config.host, port: typeof server.address() === 'object' ? (server.address() as { port: number }).port : config.port },
      'Message queue server started'
    );
  });

  // Phase 5.5 (hub#1015): optional Redis pub/sub for cross-pod WS
  // fan-out. Unset REDIS_URL ⇒ adapter stays null ⇒ in-process mode.
  const fanout = !storage.transactional && config.redisUrl
    ? new RedisFanoutAdapter({ url: config.redisUrl })
    : null;
  if (fanout) {
    logger.info({ redisUrl: config.redisUrl }, 'Redis fan-out adapter wired');
  }

  // Initialize WebSocket service
  const wsService = storage.transactional ? null : new WebSocketService(server, queueService, { fanout, serviceAuth, insecure,
    // Legacy per-queue ACL checks are HTTP-only. Do not permit a WS bypass.
    disabled: config.authEnabled });
  if (storage.transactional) {
    // Durable subscriptions use HTTP polling; legacy WS fan-out has no receipt authority.
    server.on('upgrade', (_request, socket) => {
      socket.end('HTTP/1.1 501 Not Implemented\r\nConnection: close\r\n\r\n');
    });
  }

  // Reuse the shared bounded lifecycle runner. Hooks run in reverse order:
  // stop admission, drain HTTP, then close queue runtimes and persistence.
  const shutdown = createShutdownManager({ logger });
  shutdown.register('storage', storage.shutdownStorage);
  shutdown.register('queue runtimes', async () => {
    await queueService.shutdownAll(5000);
    await consumerGroupManager.shutdown();
    if (fanout) await fanout.close();
  });
  shutdown.register('http', () => drainHttpServer(server, 5000));
  shutdown.register('stop admission', () => {
    draining = true;
    queueService.beginDrain();
    retentionSweeper.stop();
    wsService?.close();
  });
}

main().catch((err) => {
  logger.error({ err }, 'Failed to start server');
  process.exit(1);
});

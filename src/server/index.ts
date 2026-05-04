#!/usr/bin/env node
// Server entry point

import { loadConfig } from '../config.js';
import logger from '../logger.js';
import { QueueService } from '../services/QueueService.js';
import { RetentionSweeper } from '../services/RetentionSweeper.js';
import { WebSocketService } from '../services/WebSocketService.js';
import { initClusterManager } from '../services/ClusterManager.js';
import { initTracing, shutdownTracing } from '../tracing.js';
import { createApp } from './app.js';

async function main() {
  // Initialize OpenTelemetry tracing first
  initTracing('message-queue');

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

  const queueService = new QueueService();

  // Wire cluster into QueueService if enabled
  if (clusterManager) {
    const cluster = clusterManager.getCluster();
    if (cluster) {
      queueService.setCluster(cluster);
      logger.info('Cluster integrated with QueueService');
    }
  }

  // Start retention sweeper
  const retentionSweeper = new RetentionSweeper(queueService, 300); // 5 minutes
  retentionSweeper.start();

  const app = createApp(queueService);

  const server = app.listen(config.port, config.host, () => {
    logger.info(
      { host: config.host, port: config.port, clusterEnabled: !!clusterManager },
      'Message queue server started'
    );
  });

  // Initialize WebSocket service
  const wsService = new WebSocketService(server, queueService);

  const gracefulShutdown = async (signal: string) => {
    logger.info({ signal }, 'Shutdown signal received, beginning graceful drain');

    // 1. Mark node as draining (readiness returns false)
    // TODO: add app.setDraining(true) once health endpoint supports draining state

    // 2. Stop accepting new connections
    server.close(async (err) => {
      if (err) {
        logger.error({ err }, 'Error closing server');
      }
    });

    // 3. Wait for in-flight requests to complete (with timeout)
    const shutdownTimeoutMs = 30000; // 30s from K8s terminationGracePeriodSeconds
    const startTime = Date.now();

    // Stop background services
    retentionSweeper.stop();
    wsService.close();

    // TODO: 4. Transfer queue shard leadership to another node (once cluster is operational)
    // TODO: 5. Leave cluster cleanly via distributed-core node.stop()
    // TODO: 6. Close WAL and flush snapshots

    // Wait for graceful shutdown with timeout
    const waitForShutdown = new Promise<void>((resolve) => {
      const checkInterval = setInterval(() => {
        const elapsed = Date.now() - startTime;
        if (elapsed >= shutdownTimeoutMs) {
          logger.warn({ elapsed }, 'Shutdown timeout reached, forcing exit');
          clearInterval(checkInterval);
          resolve();
        }
      }, 1000);

      // When server.close() callback fires, we're done
      server.on('close', () => {
        clearInterval(checkInterval);
        resolve();
      });
    });

    await waitForShutdown;

    // Stop cluster manager
    if (clusterManager) {
      await clusterManager.stop();
      logger.info('Cluster manager stopped');
    }

    // Shutdown OpenTelemetry
    await shutdownTracing();

    const elapsed = Date.now() - startTime;
    logger.info({ signal, elapsed_ms: elapsed }, 'Graceful shutdown complete');
    process.exit(0);
  };

  process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
  process.on('SIGINT', () => gracefulShutdown('SIGINT'));
}

main().catch((err) => {
  logger.error({ err }, 'Failed to start server');
  process.exit(1);
});

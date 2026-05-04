#!/usr/bin/env node
// Server entry point

import { loadConfig } from '../config.js';
import logger from '../logger.js';
import { QueueService } from '../services/QueueService.js';
import { RetentionSweeper } from '../services/RetentionSweeper.js';
import { WebSocketService } from '../services/WebSocketService.js';
import { createApp } from './app.js';

async function main() {
  const config = loadConfig();
  const queueService = new QueueService();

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

  // Initialize WebSocket service
  const wsService = new WebSocketService(server, queueService);

  process.on('SIGTERM', () => {
    logger.info('SIGTERM received, shutting down gracefully');
    retentionSweeper.stop();
    wsService.close();
    server.close(() => {
      logger.info('Server closed');
      process.exit(0);
    });
  });

  process.on('SIGINT', () => {
    logger.info('SIGINT received, shutting down gracefully');
    retentionSweeper.stop();
    wsService.close();
    server.close(() => {
      logger.info('Server closed');
      process.exit(0);
    });
  });
}

main().catch((err) => {
  logger.error({ err }, 'Failed to start server');
  process.exit(1);
});

#!/usr/bin/env node
// Server entry point

import { loadConfig } from '../config.js';
import logger from '../logger.js';
import { QueueService } from '../services/QueueService.js';
import { createApp } from './app.js';

async function main() {
  const config = loadConfig();
  const queueService = new QueueService();

  const app = createApp(queueService);

  const server = app.listen(config.port, config.host, () => {
    logger.info(
      { host: config.host, port: config.port },
      'Message queue server started'
    );
  });

  process.on('SIGTERM', () => {
    logger.info('SIGTERM received, shutting down gracefully');
    server.close(() => {
      logger.info('Server closed');
      process.exit(0);
    });
  });

  process.on('SIGINT', () => {
    logger.info('SIGINT received, shutting down gracefully');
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

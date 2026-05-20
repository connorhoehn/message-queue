// Message retention sweeper - deletes expired messages

import { PeriodicSweep } from 'distributed-core';
import logger from '../logger.js';
import type { QueueService } from './QueueService.js';

export class RetentionSweeper {
  private readonly sweeper: PeriodicSweep;
  private readonly sweepIntervalMs: number;

  constructor(
    private queueService: QueueService,
    sweepIntervalSeconds: number = 300 // Default: 5 minutes
  ) {
    this.sweepIntervalMs = sweepIntervalSeconds * 1000;
    this.sweeper = new PeriodicSweep({
      intervalMs: this.sweepIntervalMs,
      fn: () => this.sweep(),
      onError: (err) => logger.error({ err }, 'Retention sweep failed'),
    });
  }

  start(): void {
    if (this.sweeper.isRunning()) {
      logger.warn({ intervalSeconds: this.sweepIntervalMs / 1000 }, 'Retention sweeper already running');
      return;
    }
    logger.info({ intervalSeconds: this.sweepIntervalMs / 1000 }, 'Starting retention sweeper');
    this.sweeper.start();
    // Run immediately on start
    void this.sweep().catch((err) => {
      logger.error({ err }, 'Retention sweep failed');
    });
  }

  stop(): void {
    void this.sweeper.stop();
    logger.info('Retention sweeper stopped');
  }

  private async sweep(): Promise<void> {
    const queues = this.queueService.listQueues();
    let totalExpired = 0;

    for (const queueName of queues) {
      const queue = this.queueService.getQueue(queueName);
      if (!queue) continue;

      const config = queue.getConfig();
      const retentionMs = config.message_retention_period_seconds * 1000;
      const expired = queue.deleteExpiredMessages(retentionMs);

      if (expired > 0) {
        totalExpired += expired;
        logger.info(
          { queue: queueName, expired, retentionSeconds: config.message_retention_period_seconds },
          'Deleted expired messages'
        );
      }
    }

    if (totalExpired > 0) {
      logger.info({ totalExpired }, 'Retention sweep complete');
    }
  }
}

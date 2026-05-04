// Message retention sweeper - deletes expired messages

import logger from '../logger.js';
import type { QueueService } from './QueueService.js';

export class RetentionSweeper {
  private intervalId: NodeJS.Timeout | null = null;
  private readonly sweepIntervalMs: number;

  constructor(
    private queueService: QueueService,
    sweepIntervalSeconds: number = 300 // Default: 5 minutes
  ) {
    this.sweepIntervalMs = sweepIntervalSeconds * 1000;
  }

  start(): void {
    if (this.intervalId) {
      logger.warn({ intervalSeconds: this.sweepIntervalMs / 1000 }, 'Retention sweeper already running');
      return;
    }

    logger.info({ intervalSeconds: this.sweepIntervalMs / 1000 }, 'Starting retention sweeper');

    this.intervalId = setInterval(() => {
      this.sweep().catch((err) => {
        logger.error({ err }, 'Retention sweep failed');
      });
    }, this.sweepIntervalMs);

    // Run immediately on start
    this.sweep().catch((err) => {
      logger.error({ err }, 'Initial retention sweep failed');
    });
  }

  stop(): void {
    if (this.intervalId) {
      clearInterval(this.intervalId);
      this.intervalId = null;
      logger.info('Retention sweeper stopped');
    }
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

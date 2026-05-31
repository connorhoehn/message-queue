// WebhookManager — handles webhook subscriptions and delivery with retry

import { PeriodicSweep, scheduleRetry } from 'distributed-core';
import type { RetryOptions } from 'distributed-core';
import { v4 as uuidv4 } from 'uuid';
import logger from '../logger.js';
import type {
  WebhookSubscription,
  WebhookEventType,
  WebhookPayload,
} from '../types/index.js';

interface WebhookDeliveryAttempt {
  webhookId: string;
  payload: WebhookPayload;
  attemptCount: number;
  nextRetryMs: number;
}

export class WebhookManager {
  private subscriptions: Map<string, Map<string, WebhookSubscription>> = new Map(); // queueName -> webhookId -> subscription
  private retryQueue: WebhookDeliveryAttempt[] = [];
  private readonly retrySweep: PeriodicSweep;
  // maxAttempts: 6 = initial delivery + 5 retries. The deferred-retry
  // queue stores rows by failed-attempt-count and consults `scheduleRetry`
  // to compute the next deadline + decide when to drop — sharing the
  // ladder math with the rest of the platform (gateway, EC, platform-api).
  private readonly retryOptions: RetryOptions = {
    maxAttempts: 6,
    initialDelayMs: 1000,
    maxDelayMs: 60000,
    multiplier: 2,
  };

  constructor() {
    // Start retry processor
    this.retrySweep = new PeriodicSweep({
      intervalMs: 5000,
      fn: () => this.processRetries(),
      onError: (err) => logger.warn({ err }, 'webhook retry sweep failed'),
    });
    this.retrySweep.start();
  }

  shutdown(): void {
    void this.retrySweep.stop();
  }

  createWebhook(
    queueName: string,
    url: string,
    events: WebhookEventType[],
    options?: { dlqThreshold?: number; queueDepthThreshold?: number }
  ): string {
    const webhookId = uuidv4();

    const subscription: WebhookSubscription = {
      id: webhookId,
      url,
      events,
      enabled: true,
      created_at: new Date().toISOString(),
      dlq_threshold: options?.dlqThreshold,
      queue_depth_threshold: options?.queueDepthThreshold,
    };

    if (!this.subscriptions.has(queueName)) {
      this.subscriptions.set(queueName, new Map());
    }

    this.subscriptions.get(queueName)!.set(webhookId, subscription);

    logger.info(
      { queue_name: queueName, webhook_id: webhookId, url, events },
      'Webhook subscription created'
    );

    return webhookId;
  }

  getWebhooks(queueName: string): WebhookSubscription[] {
    const queueWebhooks = this.subscriptions.get(queueName);
    if (!queueWebhooks) return [];

    return Array.from(queueWebhooks.values());
  }

  deleteWebhook(queueName: string, webhookId: string): boolean {
    const queueWebhooks = this.subscriptions.get(queueName);
    if (!queueWebhooks) return false;

    const deleted = queueWebhooks.delete(webhookId);
    if (deleted) {
      logger.info({ queue_name: queueName, webhook_id: webhookId }, 'Webhook subscription deleted');
    }

    return deleted;
  }

  async triggerEvent(
    queueName: string,
    event: WebhookEventType,
    data: Record<string, any>
  ): Promise<void> {
    const queueWebhooks = this.subscriptions.get(queueName);
    if (!queueWebhooks) return;

    const payload: WebhookPayload = {
      event,
      queue_name: queueName,
      timestamp: new Date().toISOString(),
      data,
    };

    for (const subscription of queueWebhooks.values()) {
      if (!subscription.enabled) continue;
      if (!subscription.events.includes(event)) continue;

      // Event-specific threshold checks
      if (event === 'dlq_threshold_exceeded' && subscription.dlq_threshold) {
        if ((data.dlq_depth ?? 0) < subscription.dlq_threshold) continue;
      }

      if (event === 'queue_depth_exceeded' && subscription.queue_depth_threshold) {
        if ((data.queue_depth ?? 0) < subscription.queue_depth_threshold) continue;
      }

      // Attempt immediate delivery
      const success = await this.deliverWebhook(subscription.url, payload);

      if (!success) {
        // Initial delivery (attempt #1) failed — defer next attempt via
        // shared DC backoff ladder. `scheduleRetry` returns null only if
        // `maxAttempts <= 1`, which we don't configure; the null guard
        // keeps the path safe under future config changes.
        const schedule = scheduleRetry(undefined, 1, this.retryOptions, Date.now());
        if (schedule) {
          this.retryQueue.push({
            webhookId: subscription.id,
            payload,
            attemptCount: 1,
            nextRetryMs: schedule.nextAttemptAt,
          });

          logger.warn(
            { webhook_id: subscription.id, url: subscription.url, event },
            'Webhook delivery failed, queued for retry'
          );
        } else {
          logger.error(
            { webhook_id: subscription.id, url: subscription.url, event },
            'Webhook delivery failed and retries are disabled — dropping'
          );
        }
      }
    }
  }

  private async deliverWebhook(url: string, payload: WebhookPayload): Promise<boolean> {
    try {
      const response = await fetch(url, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'User-Agent': 'message-queue-webhook/1.0',
        },
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(10000), // 10 second timeout
      });

      if (response.ok) {
        logger.debug({ url, event: payload.event }, 'Webhook delivered successfully');
        return true;
      }

      logger.warn(
        { url, status: response.status, event: payload.event },
        'Webhook delivery failed with non-2xx status'
      );
      return false;
    } catch (error) {
      logger.warn(
        { url, error: error instanceof Error ? error.message : 'Unknown error', event: payload.event },
        'Webhook delivery failed with exception'
      );
      return false;
    }
  }

  private async processRetries(): Promise<void> {
    const now = Date.now();
    const readyToRetry: WebhookDeliveryAttempt[] = [];
    const stillWaiting: WebhookDeliveryAttempt[] = [];

    // Partition retry queue
    for (const attempt of this.retryQueue) {
      if (attempt.nextRetryMs <= now) {
        readyToRetry.push(attempt);
      } else {
        stillWaiting.push(attempt);
      }
    }

    this.retryQueue = stillWaiting;

    // Process ready retries
    for (const attempt of readyToRetry) {
      const found = this.findSubscriptionById(attempt.webhookId);
      if (!found) {
        logger.debug({ webhook_id: attempt.webhookId }, 'Webhook subscription no longer exists, dropping retry');
        continue;
      }
      const { subscription, queueName } = found;

      const success = await this.deliverWebhook(subscription.url, attempt.payload);

      if (!success) {
        // attempt.attemptCount = failed attempts before this retry fired.
        // The call we just made was the (attemptCount + 1)th overall —
        // pass that to `scheduleRetry` which decides drop-vs-defer.
        const nextAttemptNumber = attempt.attemptCount + 1;
        const schedule = scheduleRetry(undefined, nextAttemptNumber, this.retryOptions, now);

        if (schedule === null) {
          logger.error(
            {
              queueName,
              webhook_id: attempt.webhookId,
              url: subscription.url,
              attempts: attempt.attemptCount,
              event: attempt.payload.event,
            },
            'Webhook delivery failed after max retries'
          );
        } else {
          this.retryQueue.push({
            webhookId: attempt.webhookId,
            payload: attempt.payload,
            attemptCount: nextAttemptNumber,
            nextRetryMs: schedule.nextAttemptAt,
          });

          logger.debug(
            { webhook_id: attempt.webhookId, attempt: nextAttemptNumber, backoff_ms: schedule.delayMs },
            'Webhook delivery retry scheduled'
          );
        }
      }
    }
  }

  private findSubscriptionById(
    webhookId: string,
  ): { subscription: WebhookSubscription; queueName: string } | null {
    for (const [queueName, queueWebhooks] of this.subscriptions.entries()) {
      const subscription = queueWebhooks.get(webhookId);
      if (subscription) return { subscription, queueName };
    }
    return null;
  }

  getRetryQueueSize(): number {
    return this.retryQueue.length;
  }

  clearAll(): void {
    this.subscriptions.clear();
    this.retryQueue = [];
  }
}

export const webhookManager = new WebhookManager();

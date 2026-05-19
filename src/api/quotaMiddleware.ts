// Per-client quota enforcement middleware

import { Request, Response, NextFunction } from 'express';
import { InMemoryQuotaManager, type QuotaLimits } from 'distributed-core/messaging-queue';
import logger from '../logger.js';
import { metricsCollector } from './metrics.js';

export interface QuotaConfig {
  enabled: boolean;
  defaultLimits?: QuotaLimits;
}

export class QuotaEnforcer {
  private readonly quotaManager: InMemoryQuotaManager;
  private readonly config: QuotaConfig;

  constructor(config: QuotaConfig) {
    this.config = config;
    this.quotaManager = new InMemoryQuotaManager();
  }

  /**
   * Set or update per-client quota limits.
   */
  async setClientQuota(clientId: string, limits: QuotaLimits): Promise<void> {
    await this.quotaManager.setQuota(clientId, limits);
    logger.info({ clientId, limits }, 'Client quota configured');
  }

  /**
   * Remove quota for a client.
   */
  async clearClientQuota(clientId: string): Promise<void> {
    await this.quotaManager.clearQuota(clientId);
    logger.info({ clientId }, 'Client quota cleared');
  }

  /**
   * P5.1 — fetch a single client's quota row (limits + usage).
   * Returns null when no quota is configured for the client.
   */
  async getClientQuota(
    clientId: string,
  ): Promise<{ limits: QuotaLimits; usage: unknown } | null> {
    const limits = await this.quotaManager.getQuota(clientId);
    if (!limits) return null;
    const usage = await this.quotaManager.getUsage(clientId);
    return { limits, usage };
  }

  /**
   * Get all configured quotas.
   */
  async listQuotas() {
    const quotas = await this.quotaManager.listQuotas();
    // Convert Map to plain object for JSON serialization
    if (quotas instanceof Map) {
      return Object.fromEntries(quotas);
    }
    return quotas;
  }

  /**
   * Express middleware for send-side quota enforcement.
   * Checks produce quota before allowing message send operations.
   */
  sendQuotaCheck() {
    return async (req: Request, res: Response, next: NextFunction) => {
      if (!this.config.enabled) {
        return next();
      }

      const clientId = this.extractClientId(req);
      const messageCount = this.extractMessageCount(req);

      const result = await this.quotaManager.checkProduce(clientId, messageCount);

      if (!result.allowed) {
        const retryAfterSec = result.retryAfterMs ? Math.ceil(result.retryAfterMs / 1000) : 1;
        // P5.1 — surface throttle on /metrics so operators can spot
        // runaway clients without scraping logs.
        metricsCollector.incrementQuotaThrottled(clientId, 'produce');
        logger.warn(
          { clientId, messageCount, retryAfterSec },
          'Send quota exceeded'
        );
        res.status(429)
          .header('Retry-After', retryAfterSec.toString())
          .json({
            error: 'Too Many Requests',
            message: `Send rate limit exceeded. Retry after ${retryAfterSec} seconds.`,
            retryAfterSeconds: retryAfterSec,
          });
        return;
      }

      next();
    };
  }

  /**
   * Express middleware for receive-side quota enforcement.
   * Checks consume quota before allowing message receive operations.
   */
  receiveQuotaCheck() {
    return async (req: Request, res: Response, next: NextFunction) => {
      if (!this.config.enabled) {
        return next();
      }

      const clientId = this.extractClientId(req);
      const maxMessages = this.extractMaxMessages(req);

      const result = await this.quotaManager.checkConsume(clientId, maxMessages);

      if (!result.allowed) {
        const retryAfterSec = result.retryAfterMs ? Math.ceil(result.retryAfterMs / 1000) : 1;
        metricsCollector.incrementQuotaThrottled(clientId, 'consume');
        logger.warn(
          { clientId, maxMessages, retryAfterSec },
          'Receive quota exceeded'
        );
        res.status(429)
          .header('Retry-After', retryAfterSec.toString())
          .json({
            error: 'Too Many Requests',
            message: `Receive rate limit exceeded. Retry after ${retryAfterSec} seconds.`,
            retryAfterSeconds: retryAfterSec,
          });
        return;
      }

      next();
    };
  }

  /**
   * Extract client identifier from request.
   * Uses X-API-Key, X-Client-ID, Authorization header, falling back to X-Forwarded-For or remote IP.
   */
  private extractClientId(req: Request): string {
    // Try X-API-Key first (matches auth middleware)
    const apiKey = req.header('X-API-Key');
    if (apiKey) {
      return apiKey;
    }

    // Try Authorization: Bearer <token>
    const authHeader = req.header('Authorization');
    if (authHeader?.startsWith('Bearer ')) {
      return authHeader.substring(7);
    }

    // Fallback to X-Client-ID or IP
    return (
      req.header('X-Client-ID') ||
      req.header('X-Forwarded-For')?.split(',')[0]?.trim() ||
      req.socket.remoteAddress ||
      'unknown'
    );
  }

  /**
   * Extract message count from send request body.
   */
  private extractMessageCount(req: Request): number {
    // Batch request has entries array
    if (req.body.entries && Array.isArray(req.body.entries)) {
      return req.body.entries.length;
    }
    // Single message
    return 1;
  }

  /**
   * Extract max_messages from receive request query.
   */
  private extractMaxMessages(req: Request): number {
    const maxMessages = parseInt(req.query.max_messages as string, 10);
    return isNaN(maxMessages) ? 1 : Math.min(maxMessages, 10);
  }
}

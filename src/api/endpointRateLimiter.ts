// Global endpoint-level rate limiting middleware

import { Request, Response, NextFunction } from 'express';
import { InMemoryQuotaManager, type QuotaLimits } from 'distributed-core/messaging-queue';
import logger from '../logger.js';

export interface EndpointRateLimitConfig {
  sendRateLimit?: number; // messages per second, undefined = no limit
  receiveRateLimit?: number; // requests per second
  adminRateLimit?: number; // requests per second
}

export class EndpointRateLimiter {
  private readonly quotaManager: InMemoryQuotaManager;
  private readonly config: EndpointRateLimitConfig;

  constructor(config: EndpointRateLimitConfig) {
    this.config = config;
    this.quotaManager = new InMemoryQuotaManager();

    // Initialize endpoint-level quotas
    if (config.sendRateLimit) {
      this.quotaManager.setQuota('endpoint:send', {
        produceRatePerSecond: config.sendRateLimit,
      });
    }
    if (config.receiveRateLimit) {
      this.quotaManager.setQuota('endpoint:receive', {
        consumeRatePerSecond: config.receiveRateLimit,
      });
    }
    if (config.adminRateLimit) {
      this.quotaManager.setQuota('endpoint:admin', {
        consumeRatePerSecond: config.adminRateLimit,
      });
    }
  }

  /**
   * Rate limit send operations (message produce).
   */
  limitSend() {
    return async (req: Request, res: Response, next: NextFunction) => {
      if (!this.config.sendRateLimit) {
        return next();
      }

      const messageCount = this.extractMessageCount(req);
      const result = await this.quotaManager.checkProduce('endpoint:send', messageCount);

      if (!result.allowed) {
        const retryAfterSec = result.retryAfterMs ? Math.ceil(result.retryAfterMs / 1000) : 1;
        logger.warn(
          { endpoint: 'send', messageCount, retryAfterSec },
          'Global send rate limit exceeded'
        );
        res.status(429)
          .header('Retry-After', retryAfterSec.toString())
          .json({
            error: 'Too Many Requests',
            message: `Global send rate limit exceeded. Retry after ${retryAfterSec} seconds.`,
            retryAfterSeconds: retryAfterSec,
          });
        return;
      }

      next();
    };
  }

  /**
   * Rate limit receive operations (message consume).
   */
  limitReceive() {
    return async (_req: Request, res: Response, next: NextFunction) => {
      if (!this.config.receiveRateLimit) {
        return next();
      }

      const result = await this.quotaManager.checkConsume('endpoint:receive', 1);

      if (!result.allowed) {
        const retryAfterSec = result.retryAfterMs ? Math.ceil(result.retryAfterMs / 1000) : 1;
        logger.warn(
          { endpoint: 'receive', retryAfterSec },
          'Global receive rate limit exceeded'
        );
        res.status(429)
          .header('Retry-After', retryAfterSec.toString())
          .json({
            error: 'Too Many Requests',
            message: `Global receive rate limit exceeded. Retry after ${retryAfterSec} seconds.`,
            retryAfterSeconds: retryAfterSec,
          });
        return;
      }

      next();
    };
  }

  /**
   * Rate limit admin operations.
   */
  limitAdmin() {
    return async (_req: Request, res: Response, next: NextFunction) => {
      if (!this.config.adminRateLimit) {
        return next();
      }

      const result = await this.quotaManager.checkConsume('endpoint:admin', 1);

      if (!result.allowed) {
        const retryAfterSec = result.retryAfterMs ? Math.ceil(result.retryAfterMs / 1000) : 1;
        logger.warn(
          { endpoint: 'admin', retryAfterSec },
          'Global admin rate limit exceeded'
        );
        res.status(429)
          .header('Retry-After', retryAfterSec.toString())
          .json({
            error: 'Too Many Requests',
            message: `Global admin rate limit exceeded. Retry after ${retryAfterSec} seconds.`,
            retryAfterSeconds: retryAfterSec,
          });
        return;
      }

      next();
    };
  }

  private extractMessageCount(req: Request): number {
    // For batch operations, extract message count
    if (req.body?.messages && Array.isArray(req.body.messages)) {
      return req.body.messages.length;
    }
    // Single message
    return 1;
  }
}

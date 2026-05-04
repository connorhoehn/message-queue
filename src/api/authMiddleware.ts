// Queue-level access control middleware

import { Request, Response, NextFunction } from 'express';
import logger from '../logger.js';

export interface QueueACL {
  /** Client tokens allowed to send messages to this queue */
  allowSend: string[];
  /** Client tokens allowed to receive messages from this queue */
  allowReceive: string[];
  /** Client tokens allowed to admin operations (delete, purge, set attributes) */
  allowAdmin: string[];
}

export interface AuthConfig {
  enabled: boolean;
}

export class AuthManager {
  private readonly config: AuthConfig;
  private readonly queueACLs: Map<string, QueueACL> = new Map();

  constructor(config: AuthConfig) {
    this.config = config;
  }

  /**
   * Set ACL for a queue.
   */
  setQueueACL(queueName: string, acl: QueueACL): void {
    this.queueACLs.set(queueName, acl);
    logger.info({ queueName, acl }, 'Queue ACL configured');
  }

  /**
   * Get ACL for a queue, or null if not configured.
   */
  getQueueACL(queueName: string): QueueACL | null {
    return this.queueACLs.get(queueName) || null;
  }

  /**
   * Remove ACL for a queue.
   */
  clearQueueACL(queueName: string): void {
    this.queueACLs.delete(queueName);
    logger.info({ queueName }, 'Queue ACL cleared');
  }

  /**
   * List all queue ACLs.
   */
  listACLs(): Array<{ queueName: string; acl: QueueACL }> {
    return Array.from(this.queueACLs.entries()).map(([queueName, acl]) => ({
      queueName,
      acl,
    }));
  }

  /**
   * Middleware to enforce send permission on a queue.
   */
  requireSendPermission() {
    return (req: Request, res: Response, next: NextFunction) => {
      if (!this.config.enabled) {
        return next();
      }

      const queueName = req.params.queueName;
      const acl = this.queueACLs.get(queueName);

      if (!acl) {
        // No ACL configured for this queue - allow by default in dev mode
        return next();
      }

      const token = this.extractToken(req);
      if (!token) {
        res.status(401).json({
          error: 'Unauthorized',
          message: 'Authentication required.',
        });
        return;
      }

      if (!acl.allowSend.includes(token)) {
        logger.warn({ queueName, token }, 'Send permission denied');
        res.status(403).json({
          error: 'Forbidden',
          message: 'You do not have permission to send messages to this queue.',
        });
        return;
      }

      next();
    };
  }

  /**
   * Middleware to enforce receive permission on a queue.
   */
  requireReceivePermission() {
    return (req: Request, res: Response, next: NextFunction) => {
      if (!this.config.enabled) {
        return next();
      }

      const queueName = req.params.queueName;
      const acl = this.queueACLs.get(queueName);

      if (!acl) {
        // No ACL configured - allow by default
        return next();
      }

      const token = this.extractToken(req);
      if (!token) {
        res.status(401).json({
          error: 'Unauthorized',
          message: 'Authentication required.',
        });
        return;
      }

      if (!acl.allowReceive.includes(token)) {
        logger.warn({ queueName, token }, 'Receive permission denied');
        res.status(403).json({
          error: 'Forbidden',
          message: 'You do not have permission to receive messages from this queue.',
        });
        return;
      }

      next();
    };
  }

  /**
   * Middleware to enforce admin permission on a queue.
   */
  requireAdminPermission() {
    return (req: Request, res: Response, next: NextFunction) => {
      if (!this.config.enabled) {
        return next();
      }

      const queueName = req.params.queueName;
      const acl = this.queueACLs.get(queueName);

      if (!acl) {
        // No ACL configured - allow by default
        return next();
      }

      const token = this.extractToken(req);
      if (!token) {
        res.status(401).json({
          error: 'Unauthorized',
          message: 'Authentication required.',
        });
        return;
      }

      if (!acl.allowAdmin.includes(token)) {
        logger.warn({ queueName, token }, 'Admin permission denied');
        res.status(403).json({
          error: 'Forbidden',
          message: 'You do not have permission to perform admin operations on this queue.',
        });
        return;
      }

      next();
    };
  }

  /**
   * Extract auth token from X-API-Key or Authorization header.
   * Supports both "X-API-Key: token" and "Authorization: Bearer token" formats.
   * Returns null if no auth header present.
   */
  private extractToken(req: Request): string {
    // Try X-API-Key first
    const apiKey = req.header('X-API-Key');
    if (apiKey) {
      return apiKey;
    }

    // Try Authorization: Bearer <token>
    const authHeader = req.header('Authorization');
    if (authHeader?.startsWith('Bearer ')) {
      return authHeader.substring(7);
    }

    // Default to 'anonymous' for unauthenticated requests
    return 'anonymous';
  }
}

// Queue-level access control middleware

import { createHash, timingSafeEqual } from 'crypto';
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

/** What the API returns about an ACL: how many tokens hold each permission, never the tokens. */
export interface QueueACLSummary {
  allowSendCount: number;
  allowReceiveCount: number;
  allowAdminCount: number;
}

export interface AuthConfig {
  enabled: boolean;
  /**
   * Operator token for ACL administration and for admin operations on any
   * queue. Unset means nobody can administer ACLs while auth is on.
   */
  adminToken?: string;
}

type Permission = 'send' | 'receive' | 'admin';

/** Picks the queue a request acts on. Defaults to the `:queueName` route param. */
export type QueueResolver = (req: Request) => string | undefined;

const fromParams: QueueResolver = (req) => req.params.queueName;

const DENIED: Record<Permission, string> = {
  send: 'You do not have permission to send messages to this queue.',
  receive: 'You do not have permission to receive messages from this queue.',
  admin: 'You do not have permission to perform admin operations on this queue.',
};

function digest(value: string): Buffer {
  return createHash('sha256').update(value).digest();
}

export function summarizeACL(acl: QueueACL): QueueACLSummary {
  return {
    allowSendCount: acl.allowSend.length,
    allowReceiveCount: acl.allowReceive.length,
    allowAdminCount: acl.allowAdmin.length,
  };
}

/** Returns an error message when `body` is not a well-formed QueueACL. */
export function invalidACL(body: unknown): string | null {
  if (!body || typeof body !== 'object') return 'ACL body must be an object';
  const b = body as Record<string, unknown>;
  for (const field of ['allowSend', 'allowReceive', 'allowAdmin']) {
    const value = b[field];
    if (!Array.isArray(value) || !value.every((v) => typeof v === 'string' && v.length > 0)) {
      return `${field} must be an array of non-empty strings`;
    }
  }
  return null;
}

export class AuthManager {
  private readonly config: AuthConfig;
  private readonly queueACLs: Map<string, QueueACL> = new Map();
  private readonly adminDigest: Buffer | null;

  constructor(config: AuthConfig) {
    this.config = config;
    const admin = config.adminToken?.trim();
    this.adminDigest = admin ? digest(admin) : null;
  }

  /**
   * Set ACL for a queue.
   */
  setQueueACL(queueName: string, acl: QueueACL): void {
    this.queueACLs.set(queueName, {
      allowSend: [...acl.allowSend],
      allowReceive: [...acl.allowReceive],
      allowAdmin: [...acl.allowAdmin],
    });
    logger.info({ queueName, ...summarizeACL(acl) }, 'Queue ACL configured');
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

  /** True when `token` is the configured operator admin token. */
  isAdminToken(token: string | null): boolean {
    if (!token || !this.adminDigest) return false;
    return timingSafeEqual(digest(token), this.adminDigest);
  }

  /**
   * For list routes: which queues may this caller see? `null` when the
   * caller is unauthenticated while auth is on (respond 401). Otherwise a
   * predicate — everything when auth is off or for the admin token, else
   * only queues whose ACL grants the token any permission.
   */
  queueVisibility(req: Request): ((queueName: string) => boolean) | null {
    if (!this.config.enabled) return () => true;
    const token = this.extractToken(req);
    if (!token) return null;
    if (this.isAdminToken(token)) return () => true;
    return (queueName) => {
      const acl = this.queueACLs.get(queueName);
      return Boolean(acl && (acl.allowSend.includes(token)
        || acl.allowReceive.includes(token) || acl.allowAdmin.includes(token)));
    };
  }

  /**
   * Middleware for operator-only routes (ACL administration). Requires the
   * configured admin token whenever auth is on.
   */
  requireGlobalAdmin() {
    return (req: Request, res: Response, next: NextFunction) => {
      if (!this.config.enabled) return next();
      const token = this.extractToken(req);
      if (!token) return this.unauthorized(res);
      if (!this.isAdminToken(token)) {
        logger.warn({ path: req.path }, 'Global admin permission denied');
        res.status(403).json({ error: 'Forbidden', message: 'Admin token required.' });
        return;
      }
      next();
    };
  }

  /**
   * Middleware to enforce send permission on a queue.
   */
  requireSendPermission(resolveQueue: QueueResolver = fromParams) {
    return this.requirePermission('send', resolveQueue);
  }

  /**
   * Middleware to enforce receive permission on a queue.
   */
  requireReceivePermission(resolveQueue: QueueResolver = fromParams) {
    return this.requirePermission('receive', resolveQueue);
  }

  /**
   * Middleware to enforce admin permission on a queue. The operator admin
   * token also passes, so queues with no ACL can still be administered.
   */
  requireAdminPermission(resolveQueue: QueueResolver = fromParams) {
    return this.requirePermission('admin', resolveQueue);
  }

  private requirePermission(permission: Permission, resolveQueue: QueueResolver) {
    return (req: Request, res: Response, next: NextFunction) => {
      if (!this.config.enabled) {
        return next();
      }

      const resolved = resolveQueue(req);
      const queueName = typeof resolved === 'string' && resolved.length > 0 ? resolved : undefined;
      const token = this.extractToken(req);
      if (!token) return this.unauthorized(res);

      if (permission === 'admin' && this.isAdminToken(token)) return next();

      // Once auth is on, a queue with no access list is closed to everyone
      // except the operator admin token (admin operations only).
      const acl = queueName ? this.queueACLs.get(queueName) : undefined;
      const allowed =
        permission === 'send' ? acl?.allowSend
        : permission === 'receive' ? acl?.allowReceive
        : acl?.allowAdmin;

      if (!allowed || !allowed.includes(token)) {
        logger.warn({ queueName, permission, hasAcl: Boolean(acl) }, 'Queue permission denied');
        res.status(403).json({ error: 'Forbidden', message: DENIED[permission] });
        return;
      }

      next();
    };
  }

  private unauthorized(res: Response): void {
    res.status(401).json({
      error: 'Unauthorized',
      message: 'Authentication required.',
    });
  }

  /**
   * Extract auth token from X-API-Key or Authorization header.
   * Supports both "X-API-Key: token" and "Authorization: Bearer token" formats.
   * Returns null if no token is present.
   */
  private extractToken(req: Request): string | null {
    const apiKey = req.header('X-API-Key')?.trim();
    if (apiKey) {
      return apiKey;
    }

    const authHeader = req.header('Authorization');
    if (authHeader?.startsWith('Bearer ')) {
      const token = authHeader.substring(7).trim();
      return token || null;
    }

    return null;
  }
}

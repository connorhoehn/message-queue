// Internal audit-emit helper — fire-and-forget, never throws.
//
// Extracted from src/api/routes.ts so the actor-resolution fallback and
// the defensive catch around `auditLog.log` are directly unit-testable
// without spinning up the full HTTP router. Behavior is byte-identical
// to the inline copies that used to live in routes.ts.

import type { Request } from 'express';
import { auditLog } from '../services/AuditLog.js';
import logger from '../logger.js';

/**
 * Resolve the actor identity stamped on an audit entry. Fallback chain:
 * `x-client-id` → `x-api-key` → `'unknown'`. Both headers are read raw,
 * matching the historic behavior (Express normalizes header names to
 * lower-case; values are strings or undefined at this layer).
 */
export function actorFromRequest(req: Request): string {
  return (
    (req.headers['x-client-id'] as string | undefined) ??
    (req.headers['x-api-key'] as string | undefined) ??
    'unknown'
  );
}

/**
 * Fire-and-forget admin-op audit emit. Swallows any throw from
 * `auditLog.log` and warn-logs instead — admin handlers must never
 * fail because the audit backend is wedged. Callers do not await.
 */
export function emitAdminAudit(
  req: Request,
  operation: string,
  target_resource: string,
  extra: { old_value?: unknown; new_value?: unknown } = {},
): void {
  try {
    auditLog.log({
      client_id: actorFromRequest(req),
      operation,
      target_resource,
      ...extra,
    });
  } catch (e) {
    logger.warn({ operation, err: e }, 'audit emit failed (non-fatal)');
  }
}

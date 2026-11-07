// Consumer-group routes — extracted from api/routes.ts (hub#1248) so the
// 8 endpoints clustered around lines 700-832 sit in a focused module
// instead of the 1092-LOC monolith. No behavior change.

import type { Request, RequestHandler, Router } from 'express';
import type { QueueService } from '../../services/QueueService.js';
import type { AuthManager } from '../authMiddleware.js';

function namedQueue(req: Request): string | undefined {
  const fromBody = (req.body as { queue_name?: unknown } | undefined)?.queue_name;
  if (typeof fromBody === 'string' && fromBody.length > 0) return fromBody;
  const fromQuery = req.query.queue_name;
  return typeof fromQuery === 'string' && fromQuery.length > 0 ? fromQuery : undefined;
}

/**
 * Access control. Consumer groups are process-global, so each group is
 * bound to the first queue it is created or joined under; every later
 * call is authorised against that queue (receive permission; queue admin
 * for delete and offset commits), whatever queue the caller names. An
 * unbound group is authorised against the queue named in the body or the
 * `queue_name` query parameter; with auth on and no queue named, the call
 * is denied. Listing every group is operator-only.
 */
export function mountConsumerGroupRoutes(
  router: Router,
  queueService: QueueService,
  authManager: AuthManager,
  requireGlobalAdmin: RequestHandler,
): void {
  const groupQueues = new Map<string, string>();
  const groupQueue = (req: Request): string | undefined => {
    const groupId = req.params.groupId ?? (req.body as { group_id?: unknown } | undefined)?.group_id;
    const bound = typeof groupId === 'string' ? groupQueues.get(groupId) : undefined;
    return bound ?? namedQueue(req);
  };
  const bind = (groupId: string, queueName: string | undefined): void => {
    if (queueName && !groupQueues.has(groupId)) groupQueues.set(groupId, queueName);
  };
  // A bound group may not be pointed at another queue: fan-out would copy
  // that queue's messages under an authorisation granted for the bound one.
  const sameQueue: RequestHandler = (req, res, next) => {
    const groupId = req.params.groupId ?? (req.body as { group_id?: unknown } | undefined)?.group_id;
    const bound = typeof groupId === 'string' ? groupQueues.get(groupId) : undefined;
    const named = namedQueue(req);
    if (bound && named && bound !== named) {
      res.status(409).json({ error: 'consumer_group_bound_to_other_queue', group_id: groupId });
      return;
    }
    next();
  };
  const canReceive: RequestHandler[] = [authManager.requireReceivePermission(groupQueue), sameQueue];
  const canAdmin: RequestHandler[] = [authManager.requireAdminPermission(groupQueue), sameQueue];

  // Consumer group: create (explicit lifecycle)
  // wave22-c: creates a group without requiring an initial member join.
  // Body: { group_id: string, strategy?: 'range' | 'round-robin', queue_name?: string }
  // Returns: { group_id, status: 'created' } or 409 if already exists.
  router.post('/consumer-groups', ...canReceive, async (req, res, next) => {
    try {
      const groupId = req.body.group_id;
      if (typeof groupId !== 'string' || groupId.length === 0) {
        res.status(400).json({ error: 'group_id is required' });
        return;
      }
      const strategy = req.body.strategy ?? 'range';
      const queueName =
        typeof req.body.queue_name === 'string' && req.body.queue_name.length > 0
          ? (req.body.queue_name as string)
          : undefined;
      const created = await queueService.createConsumerGroup(groupId, strategy, queueName);
      if (!created) {
        res.status(409).json({ error: 'consumer_group_already_exists', group_id: groupId });
        return;
      }
      bind(groupId, queueName);
      res.status(201).json({ group_id: groupId, status: 'created' });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: delete (explicit lifecycle)
  // wave22-c: force-removes a group regardless of current membership.
  // Optional body: { queue_name?: string }
  // Returns: { success: true } or 404 if not found.
  router.delete('/consumer-groups/:groupId', ...canAdmin, async (req, res, next) => {
    try {
      const queueName =
        typeof req.body?.queue_name === 'string' && req.body.queue_name.length > 0
          ? (req.body.queue_name as string)
          : undefined;
      const removed = await queueService.deleteConsumerGroup(req.params.groupId, queueName);
      if (!removed) {
        res.status(404).json({ error: 'consumer_group_not_found', group_id: req.params.groupId });
        return;
      }
      groupQueues.delete(req.params.groupId);
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: join
  // wave21-a: accepts optional `queue_name` in the body. When provided, the
  // QueueInstance for that queue registers the group's shadow queue so
  // subsequent sends are fanned out to it immediately.
  router.post('/consumer-groups/:groupId/join', ...canReceive, async (req, res, next) => {
    try {
      const queueName =
        typeof req.body.queue_name === 'string' && req.body.queue_name.length > 0
          ? (req.body.queue_name as string)
          : undefined;
      await queueService.joinConsumerGroup(
        req.params.groupId,
        req.body.consumer_id,
        req.body.strategy,
        queueName,
      );
      bind(req.params.groupId, queueName);
      // Return all assignments after join (triggers rebalance)
      const groupInfo = queueService.getConsumerGroupInfo(req.params.groupId);
      res.json({ assignments: groupInfo.assignments });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: leave
  // wave21-a: accepts optional `queue_name` in the body. When the last
  // member leaves, the group's shadow queue is torn down on the QueueInstance.
  router.post('/consumer-groups/:groupId/leave', ...canReceive, async (req, res, next) => {
    try {
      const queueName =
        typeof req.body.queue_name === 'string' && req.body.queue_name.length > 0
          ? (req.body.queue_name as string)
          : undefined;
      await queueService.leaveConsumerGroup(
        req.params.groupId,
        req.body.consumer_id,
        queueName,
      );
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: heartbeat
  router.post('/consumer-groups/:groupId/heartbeat', ...canReceive, async (req, res, next) => {
    try {
      const alive = await queueService.heartbeatConsumerGroup(
        req.params.groupId,
        req.body.consumer_id
      );
      res.json({ alive });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: commit offset
  router.post('/consumer-groups/:groupId/offsets', ...canAdmin, async (req, res, next) => {
    try {
      await queueService.commitConsumerGroupOffset(
        req.params.groupId,
        req.body.partition,
        req.body.offset
      );
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: fetch offsets
  router.get('/consumer-groups/:groupId/offsets', ...canReceive, async (req, res, next) => {
    try {
      const offsets = await queueService.fetchConsumerGroupOffsets(req.params.groupId);
      const offsetsObj = Object.fromEntries(offsets.entries());
      res.json({ offsets: offsetsObj });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: get info
  router.get('/consumer-groups/:groupId', ...canReceive, async (req, res, next) => {
    try {
      const info = queueService.getConsumerGroupInfo(req.params.groupId);
      res.json(info);
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: list all groups
  router.get('/consumer-groups', requireGlobalAdmin, async (_req, res, next) => {
    try {
      const groups = queueService.listConsumerGroups();
      res.json({ groups });
    } catch (err) {
      next(err);
    }
  });
}

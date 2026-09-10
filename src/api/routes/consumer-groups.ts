// Consumer-group routes — extracted from api/routes.ts (hub#1248) so the
// 8 endpoints clustered around lines 700-832 sit in a focused module
// instead of the 1092-LOC monolith. No behavior change.

import type { Router } from 'express';
import type { QueueService } from '../../services/QueueService.js';

export function mountConsumerGroupRoutes(
  router: Router,
  queueService: QueueService,
): void {
  // Consumer group: create (explicit lifecycle)
  // wave22-c: creates a group without requiring an initial member join.
  // Body: { group_id: string, strategy?: 'range' | 'round-robin', queue_name?: string }
  // Returns: { group_id, status: 'created' } or 409 if already exists.
  router.post('/consumer-groups', async (req, res, next) => {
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
      res.status(201).json({ group_id: groupId, status: 'created' });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: delete (explicit lifecycle)
  // wave22-c: force-removes a group regardless of current membership.
  // Optional body: { queue_name?: string }
  // Returns: { success: true } or 404 if not found.
  router.delete('/consumer-groups/:groupId', async (req, res, next) => {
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
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: join
  // wave21-a: accepts optional `queue_name` in the body. When provided, the
  // QueueInstance for that queue registers the group's shadow queue so
  // subsequent sends are fanned out to it immediately.
  router.post('/consumer-groups/:groupId/join', async (req, res, next) => {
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
  router.post('/consumer-groups/:groupId/leave', async (req, res, next) => {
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
  router.post('/consumer-groups/:groupId/heartbeat', async (req, res, next) => {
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
  router.post('/consumer-groups/:groupId/offsets', async (req, res, next) => {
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
  router.get('/consumer-groups/:groupId/offsets', async (req, res, next) => {
    try {
      const offsets = await queueService.fetchConsumerGroupOffsets(req.params.groupId);
      const offsetsObj = Object.fromEntries(offsets.entries());
      res.json({ offsets: offsetsObj });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: get info
  router.get('/consumer-groups/:groupId', async (req, res, next) => {
    try {
      const info = queueService.getConsumerGroupInfo(req.params.groupId);
      res.json(info);
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: list all groups
  router.get('/consumer-groups', async (_req, res, next) => {
    try {
      const groups = queueService.listConsumerGroups();
      res.json({ groups });
    } catch (err) {
      next(err);
    }
  });
}

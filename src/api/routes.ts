// API routes for queue operations

import { Router } from 'express';
import type { QueueService } from '../services/QueueService.js';
import type { QuotaEnforcer } from './quotaMiddleware.js';
import type { EndpointRateLimiter } from './endpointRateLimiter.js';
import type { AuthManager } from './authMiddleware.js';
import {
  validateQueueName,
  validateMessageBody,
  validateBatchSize,
  validateVisibilityTimeout,
  validateDelaySeconds,
  validateMaxMessages,
} from './validation.js';
import { metricsCollector } from './metrics.js';
import { auditLog } from '../services/AuditLog.js';
import logger from '../logger.js';

export function createQueueRoutes(queueService: QueueService, quotaEnforcer: QuotaEnforcer, authManager: AuthManager, endpointRateLimiter: EndpointRateLimiter) {
  const router = Router();

  // Create queue
  router.post('/queues', async (req, res, next) => {
    try {
      validateQueueName(req.body.queue_name);
      const response = await queueService.createQueue(req.body);
      res.status(201).json(response);
    } catch (err) {
      next(err);
    }
  });

  // List queues
  router.get('/queues', async (req, res) => {
    const prefix = req.query.prefix as string | undefined;
    const queues = queueService.listQueues(prefix);
    res.json({ queues });
  });

  // Delete queue
  router.delete('/queues/:queueName', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      const response = await queueService.deleteQueue({
        queue_name: req.params.queueName,
      });
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Get queue attributes
  router.get('/queues/:queueName/attributes', async (req, res, next) => {
    try {
      const response = await queueService.getQueueAttributes({
        queue_name: req.params.queueName,
        attribute_names: req.query.attributes as string[] | undefined,
      });
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Inspect queue (deep stats for admin UI)
  router.get('/queues/:queueName/inspect', async (req, res, next) => {
    try {
      const queue = queueService.getQueue(req.params.queueName);
      if (!queue) {
        res.status(404).json({ error: `Queue ${req.params.queueName} does not exist` });
        return;
      }
      const attrs = await queueService.getQueueAttributes({
        queue_name: req.params.queueName,
      });
      const approxMessages = parseInt(attrs.attributes.ApproximateNumberOfMessages || '0', 10);
      const approxNotVisible = parseInt(attrs.attributes.ApproximateNumberOfMessagesNotVisible || '0', 10);
      res.json({
        total_messages: approxMessages + approxNotVisible,
        in_flight_messages: approxNotVisible,
        oldest_message_age_seconds: 0,
        stuck_messages: 0,
        paused: false,
      });
    } catch (err) {
      next(err);
    }
  });

  // Set queue attributes
  router.patch('/queues/:queueName/attributes', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      await queueService.setQueueAttributes(req.params.queueName, req.body);
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Set queue schema
  router.put('/queues/:queueName/schema', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      queueService.setQueueSchema(req.params.queueName, req.body);
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Get queue schema
  router.get('/queues/:queueName/schema', async (req, res, next) => {
    try {
      const schema = queueService.getQueueSchema(req.params.queueName);
      if (!schema) {
        res.status(404).json({ error: 'Schema not configured for this queue' });
        return;
      }
      res.json({ schema });
    } catch (err) {
      next(err);
    }
  });

  // Clear queue schema
  router.delete('/queues/:queueName/schema', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      queueService.clearQueueSchema(req.params.queueName);
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Send message
  router.post('/queues/:queueName/messages', endpointRateLimiter.limitSend(), authManager.requireSendPermission(), quotaEnforcer.sendQuotaCheck(), async (req, res, next) => {
    try {
      validateQueueName(req.params.queueName);
      validateMessageBody(req.body.message_body);
      if (req.body.delay_seconds !== undefined) {
        validateDelaySeconds(req.body.delay_seconds);
      }
      const response = await queueService.sendMessage({
        queue_name: req.params.queueName,
        ...req.body,
      });
      metricsCollector.incrementMessagesSent();
      res.status(201).json(response);
    } catch (err) {
      next(err);
    }
  });

  // Send message batch
  router.post('/queues/:queueName/messages/batch', endpointRateLimiter.limitSend(), authManager.requireSendPermission(), quotaEnforcer.sendQuotaCheck(), async (req, res, next) => {
    try {
      validateQueueName(req.params.queueName);
      validateBatchSize(req.body.entries);
      for (const entry of req.body.entries) {
        validateMessageBody(entry.message_body);
        if (entry.delay_seconds !== undefined) {
          validateDelaySeconds(entry.delay_seconds);
        }
      }
      const response = await queueService.sendMessageBatch({
        queue_name: req.params.queueName,
        entries: req.body.entries,
      });
      res.status(200).json(response);
    } catch (err) {
      next(err);
    }
  });

  // Receive message
  router.get('/queues/:queueName/messages', endpointRateLimiter.limitReceive(), authManager.requireReceivePermission(), quotaEnforcer.receiveQuotaCheck(), async (req, res, next) => {
    try {
      validateQueueName(req.params.queueName);

      const maxMessages = req.query.maxMessages
        ? parseInt(req.query.maxMessages as string, 10)
        : undefined;
      if (maxMessages !== undefined) {
        validateMaxMessages(maxMessages);
      }

      const visibilityTimeout = req.query.visibilityTimeout
        ? parseInt(req.query.visibilityTimeout as string, 10)
        : undefined;
      if (visibilityTimeout !== undefined) {
        validateVisibilityTimeout(visibilityTimeout);
      }

      const response = await queueService.receiveMessage({
        queue_name: req.params.queueName,
        max_number_of_messages: maxMessages,
        visibility_timeout: visibilityTimeout,
        wait_time_seconds: req.query.waitTimeSeconds
          ? parseInt(req.query.waitTimeSeconds as string, 10)
          : undefined,
      });
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Delete message
  router.delete('/queues/:queueName/messages/:receiptHandle', async (req, res, next) => {
    try {
      const response = await queueService.deleteMessage({
        queue_name: req.params.queueName,
        receipt_handle: req.params.receiptHandle,
      });
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Change message visibility
  router.patch('/queues/:queueName/messages/:receiptHandle', async (req, res, next) => {
    try {
      validateQueueName(req.params.queueName);
      validateVisibilityTimeout(req.body.visibility_timeout);
      const response = await queueService.changeMessageVisibility({
        queue_name: req.params.queueName,
        receipt_handle: req.params.receiptHandle,
        visibility_timeout: req.body.visibility_timeout,
      });
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Purge queue
  router.post('/queues/:queueName/purge', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      const response = await queueService.purgeQueue({
        queue_name: req.params.queueName,
      });
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Redrive messages from DLQ
  router.post('/queues/:sourceName/redrive', async (req, res, next) => {
    try {
      const response = await queueService.redriveMessages({
        source_queue_name: req.params.sourceName,
        target_queue_name: req.body.target_queue_name,
        max_messages: req.body.max_messages,
      });
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Inspect DLQ messages
  router.get('/queues/:queueName/dlq/inspect', async (req, res, next) => {
    try {
      const maxMessages = parseInt(req.query.max_messages as string) || 10;
      const messages = await queueService.inspectDLQ(req.params.queueName, maxMessages);
      res.json({ messages });
    } catch (err) {
      next(err);
    }
  });

  // Purge DLQ
  router.post('/queues/:queueName/dlq/purge', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      const count = await queueService.purgeDLQ(req.params.queueName);
      res.json({ purged_count: count });
    } catch (err) {
      next(err);
    }
  });

  // Redrive single message from DLQ
  router.post('/queues/:queueName/dlq/redrive/:messageId', async (req, res, next) => {
    try {
      const success = await queueService.redriveMessageById(
        req.params.queueName,
        req.params.messageId
      );
      if (success) {
        res.json({ success: true, message_id: req.params.messageId });
      } else {
        res.status(404).json({ error: 'Message not found in DLQ' });
      }
    } catch (err) {
      next(err);
    }
  });

  // Replay messages from offset or timestamp
  router.post('/queues/:queueName/replay', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      const response = await queueService.replayMessages({
        queue_name: req.params.queueName,
        from_offset: req.body.from_offset,
        from_timestamp: req.body.from_timestamp,
        target_queue_name: req.body.target_queue_name,
      });
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Create webhook subscription
  router.put('/queues/:queueName/webhooks', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      const webhookId = queueService.createWebhook(
        req.params.queueName,
        req.body.url,
        req.body.events,
        {
          dlqThreshold: req.body.dlq_threshold,
          queueDepthThreshold: req.body.queue_depth_threshold,
        }
      );
      res.json({ webhook_id: webhookId });
    } catch (err) {
      next(err);
    }
  });

  // Get webhook subscriptions
  router.get('/queues/:queueName/webhooks', async (req, res, next) => {
    try {
      const webhooks = queueService.getWebhooks(req.params.queueName);
      res.json({ webhooks });
    } catch (err) {
      next(err);
    }
  });

  // Delete webhook subscription
  router.delete('/queues/:queueName/webhooks/:webhookId', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      const success = queueService.deleteWebhook(req.params.queueName, req.params.webhookId);
      if (success) {
        res.json({ success: true });
      } else {
        res.status(404).json({ error: 'Webhook not found' });
      }
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: join
  router.post('/consumer-groups/:groupId/join', async (req, res, next) => {
    try {
      await queueService.joinConsumerGroup(
        req.params.groupId,
        req.body.consumer_id,
        req.body.strategy
      );
      // Return all assignments after join (triggers rebalance)
      const groupInfo = queueService.getConsumerGroupInfo(req.params.groupId);
      res.json({ assignments: groupInfo.assignments });
    } catch (err) {
      next(err);
    }
  });

  // Consumer group: leave
  router.post('/consumer-groups/:groupId/leave', async (req, res, next) => {
    try {
      await queueService.leaveConsumerGroup(req.params.groupId, req.body.consumer_id);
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

  // Admin: Set client quota
  router.put('/admin/quotas/:clientId', async (req, res, next) => {
    try {
      await quotaEnforcer.setClientQuota(req.params.clientId, req.body);
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Admin: Clear client quota
  router.delete('/admin/quotas/:clientId', async (req, res, next) => {
    try {
      await quotaEnforcer.clearClientQuota(req.params.clientId);
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Admin: List all quotas
  router.get('/admin/quotas', async (_req, res, next) => {
    try {
      const quotas = await quotaEnforcer.listQuotas();
      res.json({ quotas });
    } catch (err) {
      next(err);
    }
  });

  // Admin: Set queue ACL
  router.put('/admin/acls/:queueName', endpointRateLimiter.limitAdmin(), async (req, res, next) => {
    try {
      authManager.setQueueACL(req.params.queueName, req.body);
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Admin: Get queue ACL
  router.get('/admin/acls/:queueName', async (req, res, next) => {
    try {
      const acl = authManager.getQueueACL(req.params.queueName);
      if (!acl) {
        res.status(404).json({ error: 'ACL not found' });
        return;
      }
      res.json({ acl });
    } catch (err) {
      next(err);
    }
  });

  // Admin: Clear queue ACL
  router.delete('/admin/acls/:queueName', async (req, res, next) => {
    try {
      authManager.clearQueueACL(req.params.queueName);
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Admin: List all ACLs
  router.get('/admin/acls', async (_req, res, next) => {
    try {
      const acls = authManager.listACLs();
      res.json({ acls });
    } catch (err) {
      next(err);
    }
  });

  // Admin: Get audit log
  router.get('/admin/audit-log', async (req, res, next) => {
    try {
      const limit = parseInt(req.query.limit as string) || 100;
      const offset = parseInt(req.query.offset as string) || 0;

      const entries = auditLog.getEntries(limit, offset);
      const total = auditLog.getCount();

      res.json({
        entries,
        total,
        limit,
        offset,
      });
    } catch (err) {
      next(err);
    }
  });

  // Cross-DC replication endpoint (receiving side)
  router.post('/replicate', async (req, res, next) => {
    try {
      const { mutation, mutations, source_cluster_id } = req.body;

      // Validate replication secret if configured
      const replicationSecret = process.env.REPLICATION_SECRET;
      if (replicationSecret) {
        const authHeader = req.headers.authorization;
        if (!authHeader || authHeader !== `Bearer ${replicationSecret}`) {
          res.status(401).json({ error: 'Invalid replication credentials' });
          return;
        }
      }

      if (!source_cluster_id) {
        res.status(400).json({ error: 'Missing required field: source_cluster_id' });
        return;
      }

      // Support both single mutation (legacy) and batch mutations
      const mutationList = mutations || (mutation ? [{ remote: source_cluster_id, mutation }] : []);

      if (mutationList.length === 0) {
        res.status(400).json({ error: 'No mutations provided' });
        return;
      }

      // TODO: apply mutations to local queue state once queue clustering is implemented
      // For now, log and accept
      metricsCollector.incrementCounter('replication_mutations_received', {
        source: source_cluster_id,
        count: mutationList.length,
      });

      logger.debug(
        {
          source: source_cluster_id,
          mutationCount: mutationList.length,
        },
        'Received replication batch'
      );

      res.json({ success: true, applied: mutationList.length });
    } catch (err) {
      next(err);
    }
  });

  // Cluster status endpoint
  router.get('/cluster/status', async (_req, res, next) => {
    try {
      // TODO: wire ClusterManager once RaftNode access is resolved (#651, #646)
      // For now, return basic node info
      const nodeId = process.env.NODE_ID || 'node-0';

      res.json({
        node_id: nodeId,
        role: 'standalone', // will be 'leader' | 'follower' | 'candidate' once cluster is wired
        term: 0,
        peers: [],
        shard_assignments: [],
        uptime_seconds: Math.floor(process.uptime()),
      });
    } catch (err) {
      next(err);
    }
  });

  return router;
}

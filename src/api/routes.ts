// API routes for queue operations

import { Router } from 'express';
import type { QueueService } from '../services/QueueService.js';
import type { QuotaEnforcer } from './quotaMiddleware.js';
import { type AuthManager, invalidACL, summarizeACL } from './authMiddleware.js';
import {
  validateQueueName,
  validateMessageBody,
  validateBatchSize,
  validateVisibilityTimeout,
  validateDelaySeconds,
  validateMaxMessages,
  validateIdempotencyKey,
} from './validation.js';
import { metricsCollector } from './metrics.js';
import { BackpressureError } from '../services/BackpressureError.js';
import { QueueDepthExceededError } from '../services/QueueDepthExceededError.js';
import { emitAdminAudit } from './audit-emit.js';
import { auditLog } from '../services/AuditLog.js';
import {
  applySchemaValidation,
  SchemaValidationError,
  validateReceivedMessage,
  type SchemaValidationDeps,
} from './schemaValidation.js';
import {
  CrossDCReplicationService,
  ReplicationAlreadyRunningError,
  pairKey,
} from '../services/CrossDCReplication.js';
import { mountSubscriptionRoutes } from './routes/subscriptions.js';
import { mountConsumerGroupRoutes } from './routes/consumer-groups.js';

export interface QueueRoutesOptions {
  /**
   * Phase 5 (wave3-mq-7): when provided, enables event-catalog-backed
   * schema validation on `POST /queues/{name}/messages`. When omitted,
   * the publish path is byte-identical to before — schema validation
   * is purely additive.
   */
  schemaValidation?: SchemaValidationDeps;
  /**
   * Phase 3 (hub#1011): map of cross-DC replication services keyed by
   * `source:target`. When omitted, the admin/replication routes still
   * mount but report an empty pair list.
   */
  replicationServices?: Map<string, CrossDCReplicationService>;
}

export function createQueueRoutes(
  queueService: QueueService,
  quotaEnforcer: QuotaEnforcer,
  authManager: AuthManager,
  options: QueueRoutesOptions = {},
) {
  const router = Router();
  // Operator-only surfaces (ACLs, quotas, audit trails, schema reads) need
  // the MQ_ADMIN_TOKEN whenever auth is on.
  const requireGlobalAdmin = authManager.requireGlobalAdmin();
  mountSubscriptionRoutes(router, queueService, authManager);
  const schemaDeps = options.schemaValidation;
  const replicationServices =
    options.replicationServices ?? new Map<string, CrossDCReplicationService>();

  // Create queue
  // Queue creation and configuration are operator-only.
  router.post('/queues', requireGlobalAdmin, async (req, res, next) => {
    try {
      validateQueueName(req.body.queue_name);
      const response = await queueService.createQueue(req.body);
      emitAdminAudit(req, 'queue.created', `queue=${req.body.queue_name}`, {
        new_value: req.body,
      });
      res.status(201).json(response);
    } catch (err) {
      next(err);
    }
  });

  // Idempotent create-or-noop-or-conflict (Phase 4.1). The url-path queue
  // name takes precedence over any queue_name in the body so callers can
  // safely retry the same PUT.
  //
  //   201 — queue did not exist; created with the requested config.
  //   200 — queue existed with matching config (no change made).
  //   409 — queue existed with differing config; body lists per-field
  //         deltas under `conflicts`.
  router.put('/queues/:queueName', requireGlobalAdmin, async (req, res, next) => {
    try {
      const queueName = req.params.queueName;
      validateQueueName(queueName);
      const body = { ...(req.body ?? {}), queue_name: queueName };
      const result = await queueService.ensureQueue(body);
      if (result.status === 'created') {
        emitAdminAudit(req, 'queue.created', `queue=${queueName}`, {
          new_value: body,
        });
        res.status(201).json({
          status: 'created',
          queue_url: result.queue_url,
          queue_arn: result.queue_arn,
        });
        return;
      }
      if (result.status === 'noop') {
        res.status(200).json({
          status: 'noop',
          queue_url: result.queue_url,
          queue_arn: result.queue_arn,
        });
        return;
      }
      res.status(409).json({
        status: 'conflict',
        error: 'configuration_conflict',
        queue_url: result.queue_url,
        queue_arn: result.queue_arn,
        conflicts: result.conflicts ?? [],
      });
    } catch (err) {
      next(err);
    }
  });

  // List queues
  router.get('/queues', async (req, res, next) => {
    try {
      // Callers see only the queues their token holds a permission on.
      const visible = authManager.queueVisibility(req);
      if (!visible) {
        res.status(401).json({ error: 'Unauthorized', message: 'Authentication required.' });
        return;
      }
      const prefix = req.query.prefix as string | undefined;
      const queues = (await queueService.listQueuesAsync(prefix)).filter(visible);
      res.json({ queues });
    } catch (error) { next(error); }
  });

  // Delete queue
  router.delete('/queues/:queueName', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      const response = await queueService.deleteQueue({
        queue_name: req.params.queueName,
      });
      emitAdminAudit(req, 'queue.deleted', `queue=${req.params.queueName}`);
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Get queue attributes
  router.get('/queues/:queueName/attributes', authManager.requireReceivePermission(), async (req, res, next) => {
    try {
      const response = await queueService.getQueueAttributes({
        queue_name: req.params.queueName,
        attribute_names: req.query.attributes as string[] | undefined,
      });
      // Add snake_case aliases alongside the PascalCase keys for compatibility
      const attrs = response.attributes as Record<string, unknown>;
      if (attrs.ApproximateNumberOfMessages !== undefined)
        attrs.approximate_number_of_messages = parseInt(attrs.ApproximateNumberOfMessages as string, 10);
      if (attrs.ApproximateNumberOfMessagesNotVisible !== undefined)
        attrs.approximate_number_of_messages_not_visible = parseInt(attrs.ApproximateNumberOfMessagesNotVisible as string, 10);
      if (attrs.ApproximateNumberOfMessagesInDLQ !== undefined)
        attrs.approximate_number_of_messages_in_dlq = parseInt(attrs.ApproximateNumberOfMessagesInDLQ as string, 10);
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Inspect queue (deep stats for admin UI)
  router.get('/queues/:queueName/inspect', authManager.requireReceivePermission(), async (req, res, next) => {
    try {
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
      emitAdminAudit(req, 'queue.attributes.changed', `queue=${req.params.queueName}`, {
        new_value: req.body,
      });
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Per-queue inline JSON Schema — set, get, delete.
  //
  // P4.2: schemas default to advisory (stored for inspection, not
  // enforced on send). Pass `?enforce=true` on PUT to opt into
  // strict server-side validation. GET returns both the schema and
  // the current `enforce` state.
  router.put('/queues/:queueName/schema', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      if (!req.body || typeof req.body !== 'object') {
        res.status(400).json({ error: 'Request body must be a JSON Schema object' });
        return;
      }
      const enforce = req.query.enforce === 'true';
      queueService.setQueueSchema(req.params.queueName, req.body, { enforce });
      emitAdminAudit(req, 'schema.set', `queue=${req.params.queueName}`, {
        new_value: { enforce, schema: req.body },
      });
      res.json({ success: true, enforce });
    } catch (err) {
      next(err);
    }
  });

  router.get('/queues/:queueName/schema', requireGlobalAdmin, async (req, res, next) => {
    try {
      const schema = queueService.getQueueSchema(req.params.queueName);
      if (!schema) {
        res.status(404).json({ error: 'No schema configured for this queue' });
        return;
      }
      const enforce = queueService.isQueueSchemaEnforced(req.params.queueName);
      res.json({ schema, enforce });
    } catch (err) {
      next(err);
    }
  });

  router.delete('/queues/:queueName/schema', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      queueService.clearQueueSchema(req.params.queueName);
      emitAdminAudit(req, 'schema.removed', `queue=${req.params.queueName}`);
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Send message
  router.post('/queues/:queueName/messages', authManager.requireSendPermission(), quotaEnforcer.sendQuotaCheck(), async (req, res, next) => {
    try {
      validateQueueName(req.params.queueName);
      validateMessageBody(req.body.message_body);
      if (req.body.delay_seconds !== undefined) {
        validateDelaySeconds(req.body.delay_seconds);
      }

      const baseRequest = {
        queue_name: req.params.queueName,
        ...req.body,
      };

      // Phase 5 (wave3-mq-7): optional event-catalog-backed schema
      // validation. Event name is accepted via body (`event_name`) or
      // `x-event-name` header. Pinned version via `schema_version`
      // body field or `x-schema-version` header.
      if (schemaDeps) {
        const eventName =
          (typeof req.body.event_name === 'string' && req.body.event_name) ||
          (typeof req.headers['x-event-name'] === 'string' ? (req.headers['x-event-name'] as string) : undefined);
        const versionHeader = req.headers['x-schema-version'];
        const schemaVersion =
          typeof req.body.schema_version === 'number'
            ? req.body.schema_version
            : typeof versionHeader === 'string' && versionHeader.length > 0
              ? Number(versionHeader)
              : undefined;

        const validated = await applySchemaValidation(schemaDeps, {
          queueName: req.params.queueName,
          request: baseRequest,
          eventName,
          schemaVersion: Number.isFinite(schemaVersion) ? (schemaVersion as number) : undefined,
        });
        if (validated) {
          // warn-mode path (or any short-circuit that returned a response)
          metricsCollector.incrementMessagesSent();
          res.status(201).json(validated);
          return;
        }
      }

      const response = await queueService.sendMessage(baseRequest);
      metricsCollector.incrementMessagesSent();
      res.status(201).json(response);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        res.status(err.status).json(err.errorPayload);
        return;
      }
      if (err instanceof QueueDepthExceededError) {
        res.setHeader('Retry-After', String(err.retryAfter));
        res.status(err.status).json(err.errorPayload);
        return;
      }
      if (err instanceof BackpressureError) {
        res.setHeader('Retry-After', String(err.retryAfterSeconds));
        res.status(err.status).json({
          error: 'Backpressure',
          message: err.message,
          retry_after_seconds: err.retryAfterSeconds,
          queue: err.queueName,
        });
        return;
      }
      next(err);
    }
  });

  // Send message batch
  router.post('/queues/:queueName/messages/batch', authManager.requireSendPermission(), quotaEnforcer.sendQuotaCheck(), async (req, res, next) => {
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
      if (err instanceof QueueDepthExceededError) {
        res.setHeader('Retry-After', String(err.retryAfter));
        res.status(err.status).json(err.errorPayload);
        return;
      }
      if (err instanceof BackpressureError) {
        res.setHeader('Retry-After', String(err.retryAfterSeconds));
        res.status(err.status).json({
          error: 'Backpressure',
          message: err.message,
          retry_after_seconds: err.retryAfterSeconds,
          queue: err.queueName,
        });
        return;
      }
      next(err);
    }
  });

  // Search messages in queue
  router.get('/queues/:queueName/messages/search', authManager.requireReceivePermission(), async (req, res, next) => {
    try {
      validateQueueName(req.params.queueName);

      const queue = queueService.getQueue(req.params.queueName);
      if (!queue) {
        res.status(404).json({ error: `Queue ${req.params.queueName} does not exist` });
        return;
      }

      const searchTerm = (req.query.q as string || '').toLowerCase();
      const attributeFilter = req.query.attr as string | undefined; // format: key=value
      const limit = Math.min(parseInt(req.query.limit as string, 10) || 50, 100);
      const offset = parseInt(req.query.offset as string, 10) || 0;

      // Peek messages without consuming
      const peeked = await queueService.receiveMessage({
        queue_name: req.params.queueName,
        max_number_of_messages: Math.min(limit * 2, 100),
        visibility_timeout: 1, // Short timeout since we're just searching
      });

      let results = peeked.messages || [];

      // Filter by message ID (exact match)
      if (searchTerm && results.some(m => m.message_id.toLowerCase() === searchTerm)) {
        results = results.filter(m => m.message_id.toLowerCase() === searchTerm);
      }
      // Filter by body content (substring match)
      else if (searchTerm) {
        results = results.filter(m => m.body.toLowerCase().includes(searchTerm));
      }

      // Filter by attribute (key=value)
      if (attributeFilter && attributeFilter.includes('=')) {
        const [key, value] = attributeFilter.split('=');
        results = results.filter(m =>
          m.attributes && m.attributes[key]?.toLowerCase() === value.toLowerCase()
        );
      }

      // Pagination
      const total = results.length;
      results = results.slice(offset, offset + limit);

      res.json({
        messages: results,
        total,
        offset,
        limit,
      });
    } catch (err) {
      next(err);
    }
  });

  // Receive message
  router.get('/queues/:queueName/messages', authManager.requireReceivePermission(), quotaEnforcer.receiveQuotaCheck(), async (req, res, next) => {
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

      // Phase 4 (wave9-e): optional consumer_group_id for fan-out semantics.
      const consumerGroupId =
        typeof req.query.consumerGroupId === 'string' && req.query.consumerGroupId.length > 0
          ? req.query.consumerGroupId
          : undefined;

      const response = await queueService.receiveMessage({
        queue_name: req.params.queueName,
        max_number_of_messages: maxMessages,
        visibility_timeout: visibilityTimeout,
        wait_time_seconds: req.query.waitTimeSeconds
          ? parseInt(req.query.waitTimeSeconds as string, 10)
          : undefined,
        consumer_group_id: consumerGroupId,
        abort_signal: abortOnClientGone(res),
      });

      // Phase 21-d — opt-in receive-side schema validation. Caller
      // sets `?validateOnReceive=true`; when schemaDeps is wired,
      // each message body is validated against its declared schema
      // and a positionally-aligned report is attached to the
      // response. v1 is non-destructive — the route never drops or
      // reroutes; the consumer decides what to do with `invalid` /
      // `skipped` entries.
      const validateOnReceive = req.query.validateOnReceive === 'true';
      if (validateOnReceive && schemaDeps && response.messages.length > 0) {
        const reports = await Promise.all(
          response.messages.map(async (m) => {
            const result = await validateReceivedMessage(
              { catalogClient: schemaDeps.catalogClient, validator: schemaDeps.validator },
              m.body,
            );
            // Flatten the discriminated union into a single report shape
            // that's friendly to JSON wire transport.
            if (result.status === 'valid') {
              return {
                message_id: m.message_id,
                status: 'valid' as const,
                eventName: result.eventName,
                schemaVersion: result.schemaVersion,
                mode: result.mode,
              };
            }
            if (result.status === 'invalid') {
              return {
                message_id: m.message_id,
                status: 'invalid' as const,
                eventName: result.eventName,
                schemaVersion: result.schemaVersion,
                mode: result.mode,
                errors: result.errors,
              };
            }
            return {
              message_id: m.message_id,
              status: 'skipped' as const,
              skipReason: result.reason,
            };
          }),
        );
        res.json({ ...response, schema_validation: reports });
        return;
      }

      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // POST /queues/:queueName/messages/receive — body-based alternative to GET
  router.post('/queues/:queueName/messages/receive', authManager.requireReceivePermission(), quotaEnforcer.receiveQuotaCheck(), async (req, res, next) => {
    try {
      validateQueueName(req.params.queueName);
      const { max_number_of_messages, visibility_timeout, wait_time_seconds, consumer_group_id, subscription } = req.body ?? {};
      if (max_number_of_messages !== undefined) validateMaxMessages(max_number_of_messages);
      if (visibility_timeout !== undefined) validateVisibilityTimeout(visibility_timeout);
      const response = await queueService.receiveMessage({
        queue_name: req.params.queueName,
        max_number_of_messages,
        visibility_timeout,
        wait_time_seconds,
        consumer_group_id,
        subscription,
        abort_signal: abortOnClientGone(res),
      });
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Delete message
  router.delete('/queues/:queueName/messages/:receiptHandle', authManager.requireReceivePermission(), async (req, res, next) => {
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
  router.patch('/queues/:queueName/messages/:receiptHandle', authManager.requireReceivePermission(), async (req, res, next) => {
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
      emitAdminAudit(req, 'queue.purged', `queue=${req.params.queueName}`);
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Redrive messages from DLQ. Phase 3: accepts optional
  // `min_age_seconds` filter so callers can avoid replaying still-failing
  // messages, and writes an audit row with the caller identity.
  // Redrive publishes into the target queue, so it needs send permission there.
  const targetQueue = (req: { body?: { target_queue_name?: unknown } }) =>
    typeof req.body?.target_queue_name === 'string' ? req.body.target_queue_name : undefined;
  router.post('/queues/:sourceName/redrive', authManager.requireSendPermission(targetQueue), async (req, res, next) => {
    try {
      // Best-effort actor extraction. AuthMiddleware (if active) sets
      // `req.auth?.clientId`; default to remote IP otherwise.
      const reqAuth = (req as unknown as { auth?: { clientId?: string } }).auth;
      const actor =
        req.body.actor ??
        reqAuth?.clientId ??
        req.ip ??
        'anonymous';
      // Phase 4.4: Idempotency-Key header wins over body field.
      const headerKey = req.header('idempotency-key');
      const bodyKey =
        typeof req.body.idempotency_key === 'string'
          ? req.body.idempotency_key
          : undefined;
      const idempotencyKey = headerKey ?? bodyKey;
      if (idempotencyKey !== undefined) {
        validateIdempotencyKey(idempotencyKey);
      }
      const response = await queueService.redriveMessages({
        source_queue_name: req.params.sourceName,
        target_queue_name: req.body.target_queue_name,
        max_messages: req.body.max_messages,
        min_age_seconds: req.body.min_age_seconds,
        actor,
        idempotency_key: idempotencyKey,
      });
      emitAdminAudit(req, 'dlq.redrive', `queue=${req.params.sourceName}`, {
        new_value: {
          count: response.messages_redriven,
          target_queue_name: req.body.target_queue_name,
          idempotencyKey: idempotencyKey ?? null,
        },
      });
      res.json(response);
    } catch (err) {
      next(err);
    }
  });

  // Phase 3: list DLQ records (structured failure rows) for a queue.
  // Supports `min_age_seconds` filter + `limit`. Returns the durable
  // observability rows recorded each time a message was DLQ'd; the
  // underlying message bodies live in the DLQ queue's normal message
  // store and are still polled via `GET /queues/<dlq>/messages`.
  router.get('/queues/:queueName/dlq', authManager.requireReceivePermission(), async (req, res, next) => {
    try {
      validateQueueName(req.params.queueName);
      const minAge =
        req.query.min_age_seconds === undefined
          ? undefined
          : Number(req.query.min_age_seconds);
      const limit =
        req.query.limit === undefined ? undefined : Number(req.query.limit);
      const records = await queueService.listDlqRecords(req.params.queueName, {
        min_age_seconds: minAge,
        limit,
      });
      res.json({ records });
    } catch (err) {
      next(err);
    }
  });

  // P5 Phase 2: per-queue operation audit trail (enqueue/dequeue/delete/depth_exceeded).
  // GET /queues/:id/audit?limit=50&before=<ISO-timestamp>
  // Returns newest-first, bounded by `limit` (default 50, max 1000).
  router.get('/queues/:queueName/audit', requireGlobalAdmin, async (req, res, next) => {
    try {
      validateQueueName(req.params.queueName);
      const limit =
        req.query.limit === undefined ? 50 : Math.max(1, Math.min(1000, Number(req.query.limit)));
      const before =
        typeof req.query.before === 'string' && req.query.before.length > 0
          ? req.query.before
          : undefined;
      const records = await queueService.listQueueAudit(req.params.queueName, {
        limit: Number.isFinite(limit) ? limit : 50,
        before,
      });
      res.json({ records });
    } catch (err) {
      next(err);
    }
  });

  // Phase 3: list redrive audit entries for a source queue.
  router.get('/queues/:sourceName/redrive/audit', requireGlobalAdmin, async (req, res, next) => {
    try {
      validateQueueName(req.params.sourceName);
      const limit =
        req.query.limit === undefined ? 50 : Number(req.query.limit);
      const records = await queueService.listRedriveAudit(
        req.params.sourceName,
        limit,
      );
      res.json({ records });
    } catch (err) {
      next(err);
    }
  });

  // Consumer-group routes (8 endpoints) — extracted to a focused module
  // (hub#1248). Route order preserved so OpenAPI / swagger output stays
  // byte-identical.
  mountConsumerGroupRoutes(router, queueService, authManager, requireGlobalAdmin);

  // Admin: Set client quota
  router.put('/admin/quotas/:clientId', requireGlobalAdmin, async (req, res, next) => {
    try {
      const prior = await quotaEnforcer.getClientQuota(req.params.clientId);
      await quotaEnforcer.setClientQuota(req.params.clientId, req.body);
      // P5.4 — durable audit. Fire-and-forget; persistence handled
      // off-the-hot-path so admin call latency is unchanged.
      auditLog.log({
        client_id:
          (req.headers['x-client-id'] as string | undefined) ??
          (req.headers['x-api-key'] as string | undefined) ??
          'unknown',
        operation: 'quota:set',
        target_resource: `client_id=${req.params.clientId}`,
        old_value: prior?.limits,
        new_value: req.body,
      });
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Admin: Clear client quota
  router.delete('/admin/quotas/:clientId', requireGlobalAdmin, async (req, res, next) => {
    try {
      const prior = await quotaEnforcer.getClientQuota(req.params.clientId);
      await quotaEnforcer.clearClientQuota(req.params.clientId);
      auditLog.log({
        client_id:
          (req.headers['x-client-id'] as string | undefined) ??
          (req.headers['x-api-key'] as string | undefined) ??
          'unknown',
        operation: 'quota:clear',
        target_resource: `client_id=${req.params.clientId}`,
        old_value: prior?.limits,
      });
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Admin: List all quotas
  router.get('/admin/quotas', requireGlobalAdmin, async (_req, res, next) => {
    try {
      const quotas = await quotaEnforcer.listQuotas();
      res.json({ quotas });
    } catch (err) {
      next(err);
    }
  });

  // P5.4 — admin audit log read. Newest-first, paginated. Returns
  // entries from whichever AuditStore backs the singleton AuditLog
  // (defaults to in-memory; DdbAuditStore opt-in via wiring).
  router.get('/admin/audit', requireGlobalAdmin, async (req, res, next) => {
    try {
      const limit = req.query.limit === undefined ? 100 : Number(req.query.limit);
      const offset = req.query.offset === undefined ? 0 : Number(req.query.offset);
      const entries = await auditLog.getEntries(
        Number.isFinite(limit) ? limit : 100,
        Number.isFinite(offset) ? offset : 0,
      );
      res.json({ entries });
    } catch (err) {
      next(err);
    }
  });

  // P5.1 — single-client quota read.
  router.get('/admin/quotas/:clientId', requireGlobalAdmin, async (req, res, next) => {
    try {
      const row = await quotaEnforcer.getClientQuota(req.params.clientId);
      if (!row) {
        res
          .status(404)
          .json({ error: `No quota configured for client '${req.params.clientId}'` });
        return;
      }
      res.json({ client_id: req.params.clientId, ...row });
    } catch (err) {
      next(err);
    }
  });

  // Admin: ACL administration is operator-only. Responses report how many
  // tokens hold each permission and never echo the tokens themselves.
  // Admin: Set queue ACL
  router.put('/admin/acls/:queueName', requireGlobalAdmin, async (req, res, next) => {
    try {
      validateQueueName(req.params.queueName);
      const problem = invalidACL(req.body);
      if (problem) {
        res.status(400).json({ error: problem });
        return;
      }
      authManager.setQueueACL(req.params.queueName, req.body);
      emitAdminAudit(req, 'acl.set', `queue=${req.params.queueName}`, {
        new_value: summarizeACL(req.body),
      });
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Admin: Get queue ACL
  router.get('/admin/acls/:queueName', requireGlobalAdmin, async (req, res, next) => {
    try {
      const acl = authManager.getQueueACL(req.params.queueName);
      if (!acl) {
        res.status(404).json({ error: 'ACL not found' });
        return;
      }
      res.json({ acl: summarizeACL(acl) });
    } catch (err) {
      next(err);
    }
  });

  // Admin: Clear queue ACL
  router.delete('/admin/acls/:queueName', requireGlobalAdmin, async (req, res, next) => {
    try {
      authManager.clearQueueACL(req.params.queueName);
      emitAdminAudit(req, 'acl.removed', `queue=${req.params.queueName}`);
      res.json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  // Admin: List all ACLs
  router.get('/admin/acls', requireGlobalAdmin, async (_req, res, next) => {
    try {
      const acls = authManager.listACLs().map(({ queueName, acl }) => ({
        queueName,
        acl: summarizeACL(acl),
      }));
      res.json({ acls });
    } catch (err) {
      next(err);
    }
  });

  // -------------------------------------------------------------------------
  // hub#1011 — cross-DC replication control plane.
  //
  // Pairs are constructed at boot from `REPLICATION_PAIRS`; these routes
  // drive lifecycle (start/stop) and surface status. Mounted behind
  // `authManager.requireAdminPermission()` for parity with other admin
  // surfaces (queue delete/purge, schema set/remove, ACL set). The
  // middleware is a passthrough when no `queueName` param is present,
  // which is the case for /admin/replication/*; deployments still
  // typically gate /admin/* at the perimeter.
  // -------------------------------------------------------------------------

  function resolveReplicationPair(
    body: unknown,
  ): { service: CrossDCReplicationService; key: string } | { error: string } {
    if (!body || typeof body !== 'object') {
      return { error: 'Request body must include source_cluster_id and target_cluster_id' };
    }
    const b = body as Record<string, unknown>;
    const source = b.source_cluster_id;
    const target = b.target_cluster_id;
    if (typeof source !== 'string' || source.length === 0) {
      return { error: 'source_cluster_id is required' };
    }
    if (typeof target !== 'string' || target.length === 0) {
      return { error: 'target_cluster_id is required' };
    }
    const key = pairKey({ source_cluster_id: source, target_cluster_id: target });
    const service = replicationServices.get(key);
    if (!service) {
      return { error: `Unknown replication pair: ${key}` };
    }
    return { service, key };
  }

  router.post('/admin/replication/start', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      const resolved = resolveReplicationPair(req.body);
      if ('error' in resolved) {
        res.status(400).json({ error: resolved.error });
        return;
      }
      const { service, key } = resolved;
      let status;
      try {
        status = await service.startReplication();
      } catch (err) {
        if (err instanceof ReplicationAlreadyRunningError) {
          res.status(409).json({ error: err.message });
          return;
        }
        throw err;
      }
      emitAdminAudit(req, 'replication.start', `pair=${key}`, {
        new_value: { policy: service.getPair().policy, queues: service.getPair().queues },
      });
      res.json(status);
    } catch (err) {
      next(err);
    }
  });

  router.post('/admin/replication/stop', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      const resolved = resolveReplicationPair(req.body);
      if ('error' in resolved) {
        res.status(400).json({ error: resolved.error });
        return;
      }
      const { service, key } = resolved;
      const wasActive = service.isActive();
      const status = await service.stopReplication();
      if (wasActive) {
        emitAdminAudit(req, 'replication.stop', `pair=${key}`, {
          old_value: { policy: service.getPair().policy, queues: service.getPair().queues },
        });
      }
      res.json(status);
    } catch (err) {
      next(err);
    }
  });

  router.get('/admin/replication/status', authManager.requireAdminPermission(), async (req, res, next) => {
    try {
      const sourceQuery = req.query.source_cluster_id;
      const targetQuery = req.query.target_cluster_id;
      // Selectors are optional. When neither is given, return all pairs.
      // When either is given, filter; when both are given, must resolve
      // to a known pair (400 if not).
      if (sourceQuery || targetQuery) {
        if (typeof sourceQuery !== 'string' || typeof targetQuery !== 'string') {
          res.status(400).json({
            error: 'Both source_cluster_id and target_cluster_id must be provided together',
          });
          return;
        }
        const key = pairKey({
          source_cluster_id: sourceQuery,
          target_cluster_id: targetQuery,
        });
        const service = replicationServices.get(key);
        if (!service) {
          res.status(400).json({ error: `Unknown replication pair: ${key}` });
          return;
        }
        const status = await service.getReplicationStatusWithLag();
        res.json({ pairs: [status] });
        return;
      }
      const all = await Promise.all(
        Array.from(replicationServices.values()).map((svc) =>
          svc.getReplicationStatusWithLag(),
        ),
      );
      res.json({ pairs: all });
    } catch (err) {
      next(err);
    }
  });

  return router;
}

/**
 * An AbortSignal that fires if the response's connection closes before the
 * response was sent — the caller of a long-poll went away. `res` 'close'
 * (not `req` 'close', which fires once the request body is read) is the
 * signal for a dropped connection.
 */
function abortOnClientGone(res: import('express').Response): AbortSignal | undefined {
  if (typeof res.once !== 'function') return undefined;
  const controller = new AbortController();
  res.once('close', () => {
    if (!res.writableFinished) controller.abort();
  });
  return controller.signal;
}

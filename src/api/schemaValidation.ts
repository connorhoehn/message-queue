// Phase 5 (wave3-mq-7) — server-side schema validation wiring for the
// publish path. Pulls schemas from event-catalog via SchemaCatalogClient
// and applies the per-event validationMode.
//
// Modes (resolved per fetch from event-catalog):
//   off    — accept; no validation
//   warn   — validate; on fail, route to `{queue}-schema-invalid`
//            sub-queue, log warn, still ack with success
//   strict — validate; on fail, return HTTP 422 with structured error
//
// Behaviour when event-catalog is unreachable, returns 404, or the
// publish request omits `eventName`: treat as `off` (accept publish).
// This keeps the publish path backward-compatible — existing callers
// that don't set `eventName` see byte-identical behaviour.

import logger from '../logger.js';
import type { QueueService } from '../services/QueueService.js';
import type { SchemaValidator } from '../services/SchemaValidator.js';
import type { SchemaCatalogClient } from '../services/SchemaCatalogClient.js';
import type { SendMessageRequest, SendMessageResponse } from '../types/index.js';

export interface SchemaInvalidError {
  /** Returned to the producer when strict-mode validation rejects a publish. */
  status: 422;
  body: {
    error: {
      code: 'SCHEMA_INVALID';
      eventName: string;
      schemaName: string;
      schemaVersion: number;
      validationErrors: Array<{ path: string; message: string }>;
    };
  };
}

export class SchemaValidationError extends Error {
  readonly status = 422;
  readonly errorPayload: SchemaInvalidError['body'];

  constructor(payload: SchemaInvalidError['body']) {
    super('Schema validation failed');
    this.name = 'SchemaValidationError';
    this.errorPayload = payload;
  }
}

export interface PublishContext {
  queueName: string;
  request: SendMessageRequest;
  /** Event name from request body or header. Optional. */
  eventName?: string;
  /** Optional pinned schema version. */
  schemaVersion?: number;
}

export interface SchemaValidationDeps {
  queueService: QueueService;
  catalogClient: SchemaCatalogClient;
  validator: SchemaValidator;
}

/**
 * Apply schema validation to a pending publish.
 *
 *  - If `eventName` is absent OR the catalog returns nothing → pass-through
 *    (treat as off).
 *  - If mode is `off` → pass-through.
 *  - If mode is `warn` and validation fails → enqueue into
 *    `{queue}-schema-invalid` (auto-created if needed), log warn, and
 *    return the resulting message id with `schema_warnings` populated.
 *  - If mode is `strict` and validation fails → throw
 *    `SchemaValidationError` (caller maps to HTTP 422).
 *
 * Otherwise returns `null` — caller should proceed with the normal
 * `queueService.sendMessage` path.
 */
export async function applySchemaValidation(
  deps: SchemaValidationDeps,
  ctx: PublishContext,
): Promise<SendMessageResponse | null> {
  const { catalogClient, validator, queueService } = deps;
  const { eventName, schemaVersion, request, queueName } = ctx;

  if (!eventName) {
    return null; // pass-through
  }

  const descriptor = await catalogClient.getSchema(eventName, schemaVersion);
  if (!descriptor) {
    // Catalog miss / network failure / unknown event → off.
    return null;
  }

  if (descriptor.validationMode === 'off') {
    return null;
  }

  const result = validator.validateEvent(
    descriptor.name,
    descriptor.version,
    descriptor.schema,
    request.message_body,
  );

  if (result.valid) {
    return null;
  }

  if (descriptor.validationMode === 'strict') {
    logger.warn(
      { eventName, queueName, errors: result.errors },
      'Schema validation rejected publish (strict)',
    );
    throw new SchemaValidationError({
      error: {
        code: 'SCHEMA_INVALID',
        eventName,
        schemaName: descriptor.name,
        schemaVersion: descriptor.version,
        validationErrors: result.errors ?? [],
      },
    });
  }

  // warn mode — route to sub-queue, return ok-with-warnings.
  const subQueueName = `${queueName}-schema-invalid`;
  await ensureSubQueue(queueService, subQueueName);
  const subResponse = await queueService.sendMessage({
    ...request,
    queue_name: subQueueName,
  });
  logger.warn(
    { eventName, queueName, subQueue: subQueueName, errors: result.errors },
    'Schema validation routed publish to schema-invalid sub-queue (warn)',
  );
  return {
    ...subResponse,
    schema_warnings: result.errors,
    schema_invalid_queue: subQueueName,
  } as SendMessageResponse;
}

/**
 * Idempotently create the `{queue}-schema-invalid` sub-queue. Best-
 * effort: any error is logged and swallowed so a transient failure
 * doesn't block warn-mode publishes. The caller will still hit a 404
 * downstream if the queue genuinely couldn't be created, which is the
 * expected failure surface.
 */
async function ensureSubQueue(queueService: QueueService, name: string): Promise<void> {
  try {
    await queueService.ensureQueue({ queue_name: name, configuration: {} });
  } catch (err) {
    logger.warn({ queue: name, err: (err as Error).message }, 'Failed to ensure schema-invalid sub-queue');
  }
}

// ── Phase 21-c — receive-side validation ──────────────────────────────
//
// Closes the audit's "validation runs on publish but not on consume"
// gap. Consumers draining a queue can call validateReceivedMessage()
// per message body to detect schemas that drifted between publish and
// consume (e.g. publisher pinned an old version, schema since updated
// in catalog).
//
// Conventions:
//   - Message body must be a JSON-encoded `EventEnvelope` (the shape
//     event-catalog's DurableTransport produces). `eventName` is read
//     from the envelope's top-level field; `payload` is the validated
//     value. Bodies that don't deserialize as JSON or lack eventName
//     return `{ status: 'skipped', reason: '...' }` — non-catalog
//     messages pass through cleanly.
//   - Validation mode is whatever the catalog returns for this event.
//     Strict-vs-warn semantics are the *consumer's* call to enforce.
//     This helper just reports.

export type ReceiveValidationResult =
  | { status: 'valid'; eventName: string; schemaVersion: number; mode: 'off' | 'warn' | 'strict' }
  | { status: 'invalid'; eventName: string; schemaVersion: number; mode: 'warn' | 'strict'; errors: Array<{ path: string; message: string }> }
  | { status: 'skipped'; reason: 'no-event-name' | 'invalid-json' | 'catalog-miss' | 'mode-off' };

export interface ReceiveValidationDeps {
  catalogClient: SchemaCatalogClient;
  validator: SchemaValidator;
}

/**
 * Validate a single received message body against its declared schema.
 * Returns a status report; the consumer decides whether to ack, re-
 * queue, or DLQ based on the result + the reported mode.
 */
export async function validateReceivedMessage(
  deps: ReceiveValidationDeps,
  messageBody: string,
): Promise<ReceiveValidationResult> {
  let parsed: { eventName?: unknown; payload?: unknown } | null = null;
  try {
    parsed = JSON.parse(messageBody) as { eventName?: unknown; payload?: unknown };
  } catch {
    return { status: 'skipped', reason: 'invalid-json' };
  }

  const eventName = typeof parsed?.eventName === 'string' ? parsed.eventName : undefined;
  if (!eventName) {
    return { status: 'skipped', reason: 'no-event-name' };
  }

  const descriptor = await deps.catalogClient.getSchema(eventName);
  if (!descriptor) {
    return { status: 'skipped', reason: 'catalog-miss' };
  }

  if (descriptor.validationMode === 'off') {
    return { status: 'skipped', reason: 'mode-off' };
  }

  const result = deps.validator.validateEvent(
    descriptor.name,
    descriptor.version,
    descriptor.schema,
    parsed.payload,
  );

  if (result.valid) {
    return {
      status: 'valid',
      eventName,
      schemaVersion: descriptor.version,
      mode: descriptor.validationMode,
    };
  }

  return {
    status: 'invalid',
    eventName,
    schemaVersion: descriptor.version,
    mode: descriptor.validationMode,
    errors: result.errors ?? [],
  };
}

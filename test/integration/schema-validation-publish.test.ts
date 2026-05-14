// Phase 5 (wave3-mq-7) — integration tests for server-side schema
// validation wiring on the publish path. Exercises the full route +
// SchemaCatalogClient + SchemaValidator stack with a stubbed
// event-catalog fetch.
//
// Behaviours under test:
//   - eventName absent → pass-through
//   - mode=off → pass-through (no validation)
//   - mode=warn + valid payload → main queue
//   - mode=warn + invalid payload → schema-invalid sub-queue + warnings
//   - mode=strict + valid payload → 201 main queue
//   - mode=strict + invalid payload → 422 with structured error
//   - event-catalog network failure → pass-through (treated as off)
//   - 404 (unknown event) → pass-through (treated as off)
//   - cache hit on second publish → no second catalog fetch

import request from 'supertest';
import express from 'express';
import { QueueService } from '../../src/services/QueueService.js';
import { createQueueRoutes } from '../../src/api/routes.js';
import { errorHandler } from '../../src/api/errorHandler.js';
import { QuotaEnforcer } from '../../src/api/quotaMiddleware.js';
import { AuthManager } from '../../src/api/authMiddleware.js';
import { SchemaCatalogClient, type ValidationMode } from '../../src/services/SchemaCatalogClient.js';
import { SchemaValidator } from '../../src/services/SchemaValidator.js';

interface FetchScript {
  /** Optional override per call; if absent, falls back to defaultMode. */
  modeByEvent: Map<string, ValidationMode | 'network-error' | '404'>;
  /** Default mode for any event not in the map. */
  defaultMode: ValidationMode | 'network-error' | '404';
  /** Schema used for validation. */
  schema: object;
  callCount: number;
}

function makeFetchImpl(script: FetchScript): typeof fetch {
  return (async (input: RequestInfo | URL) => {
    script.callCount += 1;
    const url = typeof input === 'string' ? input : input.toString();
    const match = url.match(/\/api\/events\/([^?]+)/);
    const eventName = match ? decodeURIComponent(match[1]) : '';
    const mode = script.modeByEvent.get(eventName) ?? script.defaultMode;
    if (mode === 'network-error') {
      throw new Error('connection refused');
    }
    if (mode === '404') {
      return new Response('not found', { status: 404 });
    }
    return new Response(
      JSON.stringify({
        name: eventName,
        version: 1,
        schema: script.schema,
        validationMode: mode,
      }),
      { status: 200, headers: { 'content-type': 'application/json' } },
    );
  }) as typeof fetch;
}

function buildApp(script: FetchScript) {
  const queueService = new QueueService();
  const quotaEnforcer = new QuotaEnforcer({ enabled: false });
  const authManager = new AuthManager({ enabled: false });
  const catalogClient = new SchemaCatalogClient({
    ttlMs: 60_000,
    fetchImpl: makeFetchImpl(script),
  });
  const validator = new SchemaValidator();
  const app = express();
  app.use(express.json());
  app.use(
    '/api/v1',
    createQueueRoutes(queueService, quotaEnforcer, authManager, {
      schemaValidation: { queueService, catalogClient, validator },
    }),
  );
  app.use(errorHandler);
  return { app, queueService };
}

const userSchema = {
  type: 'object',
  properties: {
    username: { type: 'string', minLength: 3 },
    email: { type: 'string', format: 'email' },
  },
  required: ['username', 'email'],
  additionalProperties: false,
};

const validBody = JSON.stringify({ username: 'alice', email: 'a@b.co' });
const invalidBody = JSON.stringify({ username: 'a' /* too short, missing email */ });

describe('Phase 5: server-side schema validation on publish', () => {
  it('passes through when eventName is absent (backward compat)', async () => {
    const script: FetchScript = {
      modeByEvent: new Map(),
      defaultMode: 'strict',
      schema: userSchema,
      callCount: 0,
    };
    const { app } = buildApp(script);
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: 'q1', configuration: {} })
      .expect(201);
    const res = await request(app)
      .post('/api/v1/queues/q1/messages')
      .send({ message_body: 'free-form' });
    expect(res.status).toBe(201);
    expect(res.body.message_id).toBeDefined();
    expect(script.callCount).toBe(0);
  });

  it('passes through in off mode without validating', async () => {
    const script: FetchScript = {
      modeByEvent: new Map([['evt.off', 'off']]),
      defaultMode: 'off',
      schema: userSchema,
      callCount: 0,
    };
    const { app } = buildApp(script);
    await request(app).post('/api/v1/queues').send({ queue_name: 'q1', configuration: {} }).expect(201);
    const res = await request(app)
      .post('/api/v1/queues/q1/messages')
      .send({ message_body: invalidBody, event_name: 'evt.off' });
    expect(res.status).toBe(201);
    expect(res.body.message_id).toBeDefined();
    expect(script.callCount).toBe(1);
  });

  it('treats 404 from event-catalog as off (accept)', async () => {
    const script: FetchScript = {
      modeByEvent: new Map([['evt.unknown', '404']]),
      defaultMode: '404',
      schema: userSchema,
      callCount: 0,
    };
    const { app } = buildApp(script);
    await request(app).post('/api/v1/queues').send({ queue_name: 'q1', configuration: {} }).expect(201);
    const res = await request(app)
      .post('/api/v1/queues/q1/messages')
      .send({ message_body: invalidBody, event_name: 'evt.unknown' });
    expect(res.status).toBe(201);
  });

  it('treats network failure from event-catalog as off (accept)', async () => {
    const script: FetchScript = {
      modeByEvent: new Map([['evt.crash', 'network-error']]),
      defaultMode: 'network-error',
      schema: userSchema,
      callCount: 0,
    };
    const { app } = buildApp(script);
    await request(app).post('/api/v1/queues').send({ queue_name: 'q1', configuration: {} }).expect(201);
    const res = await request(app)
      .post('/api/v1/queues/q1/messages')
      .send({ message_body: invalidBody, event_name: 'evt.crash' });
    expect(res.status).toBe(201);
  });

  it('strict mode rejects invalid payload with HTTP 422 + structured error', async () => {
    const script: FetchScript = {
      modeByEvent: new Map([['evt.strict', 'strict']]),
      defaultMode: 'strict',
      schema: userSchema,
      callCount: 0,
    };
    const { app } = buildApp(script);
    await request(app).post('/api/v1/queues').send({ queue_name: 'q1', configuration: {} }).expect(201);
    const res = await request(app)
      .post('/api/v1/queues/q1/messages')
      .send({ message_body: invalidBody, event_name: 'evt.strict' });
    expect(res.status).toBe(422);
    expect(res.body).toEqual({
      error: {
        code: 'SCHEMA_INVALID',
        eventName: 'evt.strict',
        schemaName: 'evt.strict',
        schemaVersion: 1,
        validationErrors: expect.any(Array),
      },
    });
    expect(res.body.error.validationErrors.length).toBeGreaterThan(0);
  });

  it('strict mode accepts valid payload', async () => {
    const script: FetchScript = {
      modeByEvent: new Map([['evt.strict', 'strict']]),
      defaultMode: 'strict',
      schema: userSchema,
      callCount: 0,
    };
    const { app } = buildApp(script);
    await request(app).post('/api/v1/queues').send({ queue_name: 'q1', configuration: {} }).expect(201);
    const res = await request(app)
      .post('/api/v1/queues/q1/messages')
      .send({ message_body: validBody, event_name: 'evt.strict' });
    expect(res.status).toBe(201);
    expect(res.body.message_id).toBeDefined();
  });

  it('warn mode routes invalid payload to schema-invalid sub-queue', async () => {
    const script: FetchScript = {
      modeByEvent: new Map([['evt.warn', 'warn']]),
      defaultMode: 'warn',
      schema: userSchema,
      callCount: 0,
    };
    const { app, queueService } = buildApp(script);
    await request(app).post('/api/v1/queues').send({ queue_name: 'q1', configuration: {} }).expect(201);
    const res = await request(app)
      .post('/api/v1/queues/q1/messages')
      .send({ message_body: invalidBody, event_name: 'evt.warn' });
    expect(res.status).toBe(201);
    expect(res.body.message_id).toBeDefined();
    expect(res.body.schema_invalid_queue).toBe('q1-schema-invalid');
    expect(res.body.schema_warnings).toEqual(expect.any(Array));
    // Sub-queue should have been auto-created.
    expect(queueService.getQueue('q1-schema-invalid')).toBeDefined();
  });

  it('warn mode passes valid payload to main queue (no sub-queue routing)', async () => {
    const script: FetchScript = {
      modeByEvent: new Map([['evt.warn', 'warn']]),
      defaultMode: 'warn',
      schema: userSchema,
      callCount: 0,
    };
    const { app } = buildApp(script);
    await request(app).post('/api/v1/queues').send({ queue_name: 'q1', configuration: {} }).expect(201);
    const res = await request(app)
      .post('/api/v1/queues/q1/messages')
      .send({ message_body: validBody, event_name: 'evt.warn' });
    expect(res.status).toBe(201);
    expect(res.body.schema_invalid_queue).toBeUndefined();
    expect(res.body.schema_warnings).toBeUndefined();
  });

  it('reuses cached schema across publishes (single catalog fetch)', async () => {
    const script: FetchScript = {
      modeByEvent: new Map([['evt.cached', 'strict']]),
      defaultMode: 'strict',
      schema: userSchema,
      callCount: 0,
    };
    const { app } = buildApp(script);
    await request(app).post('/api/v1/queues').send({ queue_name: 'q1', configuration: {} }).expect(201);
    for (let i = 0; i < 3; i++) {
      await request(app)
        .post('/api/v1/queues/q1/messages')
        .send({ message_body: validBody, event_name: 'evt.cached' })
        .expect(201);
    }
    expect(script.callCount).toBe(1);
  });

  it('accepts eventName via x-event-name header', async () => {
    const script: FetchScript = {
      modeByEvent: new Map([['evt.header', 'strict']]),
      defaultMode: 'strict',
      schema: userSchema,
      callCount: 0,
    };
    const { app } = buildApp(script);
    await request(app).post('/api/v1/queues').send({ queue_name: 'q1', configuration: {} }).expect(201);
    const res = await request(app)
      .post('/api/v1/queues/q1/messages')
      .set('x-event-name', 'evt.header')
      .send({ message_body: invalidBody });
    expect(res.status).toBe(422);
    expect(res.body.error.code).toBe('SCHEMA_INVALID');
  });
});

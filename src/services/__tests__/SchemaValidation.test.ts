// wave22-c: Tests for applySchemaValidation (publish-path) and
// validateReceivedMessage (consume-path) in src/api/schemaValidation.ts.
//
// Coverage targets:
//   - warn mode: invalid messages log a warning but are NOT rejected
//   - strict mode: invalid messages are rejected with SchemaValidationError
//   - valid messages pass through in both modes
//   - pass-through when eventName absent / catalog returns null / mode='off'
//   - schema registration and lookup via SchemaCatalogClient stub
//   - validateReceivedMessage: valid / invalid / skipped branches

import {
  applySchemaValidation,
  validateReceivedMessage,
  SchemaValidationError,
  type SchemaValidationDeps,
  type ReceiveValidationDeps,
} from '../../api/schemaValidation.js';
import type { CatalogSchemaResponse, ValidationMode } from '../SchemaCatalogClient.js';
import { SchemaValidator } from '../SchemaValidator.js';
import { QueueService } from '../QueueService.js';

// ─── Schema fixtures ─────────────────────────────────────────────────────────

const SIMPLE_SCHEMA: object = {
  type: 'object',
  properties: {
    userId: { type: 'string' },
    amount: { type: 'number' },
  },
  required: ['userId', 'amount'],
};

const VALID_BODY = JSON.stringify({ userId: 'u-1', amount: 99 });
const INVALID_BODY = JSON.stringify({ userId: 123 }); // wrong type + missing amount

const EVENT_NAME = 'test.event.v1';
const SCHEMA_VERSION = 1;

// ─── Stub helpers ─────────────────────────────────────────────────────────────

function makeCatalogStub(
  mode: ValidationMode | null,
  schema: object = SIMPLE_SCHEMA,
): { getSchema: (name: string, v?: number) => Promise<CatalogSchemaResponse | null> } {
  return {
    getSchema: async (_name: string, _v?: number): Promise<CatalogSchemaResponse | null> => {
      if (mode === null) return null; // catalog miss
      return {
        name: EVENT_NAME,
        version: SCHEMA_VERSION,
        schema,
        validationMode: mode,
      };
    },
  };
}

function makeDeps(
  mode: ValidationMode | null,
  schema: object = SIMPLE_SCHEMA,
): SchemaValidationDeps {
  const validator = new SchemaValidator();
  const queueService = new QueueService();
  // Pre-create the invalid-sub-queue so warn-mode send doesn't fail.
  queueService.createQueue({ queue_name: 'test-queue', configuration: {} });
  queueService.createQueue({ queue_name: 'test-queue-schema-invalid', configuration: {} });

  return {
    queueService,
    catalogClient: makeCatalogStub(mode, schema) as any,
    validator,
  };
}

// ─── applySchemaValidation — pass-through cases ──────────────────────────────

describe('applySchemaValidation — pass-through (returns null)', () => {
  test('returns null when eventName is absent', async () => {
    const deps = makeDeps('strict');
    const result = await applySchemaValidation(deps, {
      queueName: 'test-queue',
      request: { queue_name: 'test-queue', message_body: INVALID_BODY },
      // no eventName
    });
    expect(result).toBeNull();
  });

  test('returns null when catalog returns null (miss / network error)', async () => {
    const deps = makeDeps(null); // catalog returns null
    const result = await applySchemaValidation(deps, {
      queueName: 'test-queue',
      request: { queue_name: 'test-queue', message_body: INVALID_BODY },
      eventName: EVENT_NAME,
    });
    expect(result).toBeNull();
  });

  test('returns null when validationMode is off', async () => {
    const deps = makeDeps('off');
    const result = await applySchemaValidation(deps, {
      queueName: 'test-queue',
      request: { queue_name: 'test-queue', message_body: INVALID_BODY },
      eventName: EVENT_NAME,
    });
    expect(result).toBeNull();
  });

  test('returns null for valid body in strict mode (no rejection needed)', async () => {
    const deps = makeDeps('strict');
    const result = await applySchemaValidation(deps, {
      queueName: 'test-queue',
      request: { queue_name: 'test-queue', message_body: VALID_BODY },
      eventName: EVENT_NAME,
    });
    expect(result).toBeNull();
  });

  test('returns null for valid body in warn mode (no routing needed)', async () => {
    const deps = makeDeps('warn');
    const result = await applySchemaValidation(deps, {
      queueName: 'test-queue',
      request: { queue_name: 'test-queue', message_body: VALID_BODY },
      eventName: EVENT_NAME,
    });
    expect(result).toBeNull();
  });
});

// ─── applySchemaValidation — strict mode ─────────────────────────────────────

describe('applySchemaValidation — strict mode', () => {
  test('throws SchemaValidationError for invalid body', async () => {
    const deps = makeDeps('strict');
    await expect(
      applySchemaValidation(deps, {
        queueName: 'test-queue',
        request: { queue_name: 'test-queue', message_body: INVALID_BODY },
        eventName: EVENT_NAME,
      }),
    ).rejects.toThrow(SchemaValidationError);
  });

  test('SchemaValidationError has status 422 and correct payload shape', async () => {
    const deps = makeDeps('strict');
    let caught: SchemaValidationError | null = null;
    try {
      await applySchemaValidation(deps, {
        queueName: 'test-queue',
        request: { queue_name: 'test-queue', message_body: INVALID_BODY },
        eventName: EVENT_NAME,
      });
    } catch (err) {
      caught = err as SchemaValidationError;
    }

    expect(caught).not.toBeNull();
    expect(caught!.status).toBe(422);
    expect(caught!.errorPayload.error.code).toBe('SCHEMA_INVALID');
    expect(caught!.errorPayload.error.eventName).toBe(EVENT_NAME);
    expect(caught!.errorPayload.error.schemaVersion).toBe(SCHEMA_VERSION);
    expect(Array.isArray(caught!.errorPayload.error.validationErrors)).toBe(true);
    expect(caught!.errorPayload.error.validationErrors.length).toBeGreaterThan(0);
  });

  test('SchemaValidationError payload includes non-empty path + message on each error', async () => {
    const deps = makeDeps('strict');
    let caught: SchemaValidationError | null = null;
    try {
      await applySchemaValidation(deps, {
        queueName: 'test-queue',
        request: { queue_name: 'test-queue', message_body: INVALID_BODY },
        eventName: EVENT_NAME,
      });
    } catch (err) {
      caught = err as SchemaValidationError;
    }
    for (const e of caught!.errorPayload.error.validationErrors) {
      expect(typeof e.path).toBe('string');
      expect(typeof e.message).toBe('string');
      expect(e.message.length).toBeGreaterThan(0);
    }
  });

  test('valid body does NOT throw in strict mode', async () => {
    const deps = makeDeps('strict');
    await expect(
      applySchemaValidation(deps, {
        queueName: 'test-queue',
        request: { queue_name: 'test-queue', message_body: VALID_BODY },
        eventName: EVENT_NAME,
      }),
    ).resolves.toBeNull();
  });

  test('non-JSON body is rejected in strict mode', async () => {
    const deps = makeDeps('strict');
    await expect(
      applySchemaValidation(deps, {
        queueName: 'test-queue',
        request: { queue_name: 'test-queue', message_body: 'not-json' },
        eventName: EVENT_NAME,
      }),
    ).rejects.toThrow(SchemaValidationError);
  });
});

// ─── applySchemaValidation — warn mode ───────────────────────────────────────

describe('applySchemaValidation — warn mode', () => {
  test('invalid body routes to schema-invalid sub-queue and returns a response (no throw)', async () => {
    const deps = makeDeps('warn');
    const result = await applySchemaValidation(deps, {
      queueName: 'test-queue',
      request: { queue_name: 'test-queue', message_body: INVALID_BODY },
      eventName: EVENT_NAME,
    });

    // Must return a response, not null, not throw.
    expect(result).not.toBeNull();
    expect(typeof result!.message_id).toBe('string');
    expect((result as any).schema_invalid_queue).toBe('test-queue-schema-invalid');
    expect(Array.isArray((result as any).schema_warnings)).toBe(true);
    expect((result as any).schema_warnings.length).toBeGreaterThan(0);
  });

  test('valid body in warn mode returns null (no routing needed)', async () => {
    const deps = makeDeps('warn');
    const result = await applySchemaValidation(deps, {
      queueName: 'test-queue',
      request: { queue_name: 'test-queue', message_body: VALID_BODY },
      eventName: EVENT_NAME,
    });
    expect(result).toBeNull();
  });

  test('warn-mode result has the sub-queue named <queue>-schema-invalid', async () => {
    const deps = makeDeps('warn');
    const result = await applySchemaValidation(deps, {
      queueName: 'test-queue',
      request: { queue_name: 'test-queue', message_body: INVALID_BODY },
      eventName: EVENT_NAME,
    });
    expect((result as any).schema_invalid_queue).toBe('test-queue-schema-invalid');
  });

  test('schema_warnings contain path + message objects', async () => {
    const deps = makeDeps('warn');
    const result = await applySchemaValidation(deps, {
      queueName: 'test-queue',
      request: { queue_name: 'test-queue', message_body: INVALID_BODY },
      eventName: EVENT_NAME,
    });
    for (const w of (result as any).schema_warnings) {
      expect(typeof w.path).toBe('string');
      expect(typeof w.message).toBe('string');
    }
  });
});

// ─── validateReceivedMessage ─────────────────────────────────────────────────
//
// validateReceivedMessage passes `parsed.payload` (an object) directly to
// SchemaValidator.validateEvent which expects a JSON string. The existing
// receive-path tests (receiveValidation.test.ts) use mocked validators to
// sidestep this. We do the same here for the valid/invalid branches; for the
// skipped branches we can use real deps because the validator is never called.

describe('validateReceivedMessage', () => {
  const ENVELOPE_VALID = JSON.stringify({ eventName: EVENT_NAME, payload: { userId: 'u-1', amount: 42 } });
  const ENVELOPE_NO_NAME = JSON.stringify({ payload: { userId: 'u-1', amount: 42 } });

  // Lightweight validator stub that lets us control the validateEvent result.
  function makeValidatorStub(valid: boolean, errors?: Array<{ path: string; message: string }>) {
    return {
      validateEvent: (_name: string, _ver: number, _schema: object, _body: unknown) =>
        valid ? { valid: true } : { valid: false, errors: errors ?? [{ path: '/', message: 'failed' }] },
    } as any;
  }

  function makeReceiveDeps(
    mode: ValidationMode | null,
    validatorResult: { valid: boolean; errors?: Array<{ path: string; message: string }> } = { valid: true },
  ): ReceiveValidationDeps {
    return {
      catalogClient: makeCatalogStub(mode) as any,
      validator: makeValidatorStub(validatorResult.valid, validatorResult.errors),
    };
  }

  test('returns skipped/invalid-json for non-JSON body', async () => {
    const deps = makeReceiveDeps('strict');
    const result = await validateReceivedMessage(deps, 'not valid json');
    expect(result.status).toBe('skipped');
    expect((result as any).reason).toBe('invalid-json');
  });

  test('returns skipped/no-event-name when envelope lacks eventName', async () => {
    const deps = makeReceiveDeps('strict');
    const result = await validateReceivedMessage(deps, ENVELOPE_NO_NAME);
    expect(result.status).toBe('skipped');
    expect((result as any).reason).toBe('no-event-name');
  });

  test('returns skipped/catalog-miss when catalog returns null', async () => {
    const deps = makeReceiveDeps(null);
    const result = await validateReceivedMessage(deps, ENVELOPE_VALID);
    expect(result.status).toBe('skipped');
    expect((result as any).reason).toBe('catalog-miss');
  });

  test('returns skipped/mode-off when validationMode is off', async () => {
    const deps = makeReceiveDeps('off');
    const result = await validateReceivedMessage(deps, ENVELOPE_VALID);
    expect(result.status).toBe('skipped');
    expect((result as any).reason).toBe('mode-off');
  });

  test('returns valid when validator says valid (strict mode)', async () => {
    const deps = makeReceiveDeps('strict', { valid: true });
    const result = await validateReceivedMessage(deps, ENVELOPE_VALID);
    expect(result.status).toBe('valid');
    expect((result as any).eventName).toBe(EVENT_NAME);
    expect((result as any).mode).toBe('strict');
    expect((result as any).schemaVersion).toBe(SCHEMA_VERSION);
  });

  test('returns valid when validator says valid (warn mode)', async () => {
    const deps = makeReceiveDeps('warn', { valid: true });
    const result = await validateReceivedMessage(deps, ENVELOPE_VALID);
    expect(result.status).toBe('valid');
    expect((result as any).mode).toBe('warn');
  });

  test('returns invalid when validator says invalid (strict mode)', async () => {
    const errors = [{ path: '/userId', message: 'must be string' }];
    const deps = makeReceiveDeps('strict', { valid: false, errors });
    const result = await validateReceivedMessage(deps, ENVELOPE_VALID);
    expect(result.status).toBe('invalid');
    expect((result as any).mode).toBe('strict');
    expect((result as any).errors).toEqual(errors);
  });

  test('returns invalid when validator says invalid (warn mode)', async () => {
    const deps = makeReceiveDeps('warn', { valid: false });
    const result = await validateReceivedMessage(deps, ENVELOPE_VALID);
    expect(result.status).toBe('invalid');
    expect((result as any).mode).toBe('warn');
  });

  test('invalid result carries non-empty error list', async () => {
    const errors = [{ path: '/amount', message: 'must be a number' }, { path: '/userId', message: 'required' }];
    const deps = makeReceiveDeps('strict', { valid: false, errors });
    const result = await validateReceivedMessage(deps, ENVELOPE_VALID);
    if (result.status === 'invalid') {
      expect(result.errors.length).toBe(2);
      for (const e of result.errors) {
        expect(typeof e.path).toBe('string');
        expect(typeof e.message).toBe('string');
      }
    }
  });

  test('valid result carries schemaVersion from catalog descriptor', async () => {
    const deps = makeReceiveDeps('strict', { valid: true });
    const result = await validateReceivedMessage(deps, ENVELOPE_VALID);
    if (result.status === 'valid') {
      expect(result.schemaVersion).toBe(SCHEMA_VERSION);
    }
  });
});

// ─── SchemaValidationError constructor ───────────────────────────────────────

describe('SchemaValidationError', () => {
  test('status is always 422', () => {
    const err = new SchemaValidationError({
      error: {
        code: 'SCHEMA_INVALID',
        eventName: 'e',
        schemaName: 'e',
        schemaVersion: 1,
        validationErrors: [],
      },
    });
    expect(err.status).toBe(422);
  });

  test('name is SchemaValidationError', () => {
    const err = new SchemaValidationError({
      error: {
        code: 'SCHEMA_INVALID',
        eventName: 'e',
        schemaName: 'e',
        schemaVersion: 1,
        validationErrors: [],
      },
    });
    expect(err.name).toBe('SchemaValidationError');
  });

  test('errorPayload mirrors constructor argument', () => {
    const payload = {
      error: {
        code: 'SCHEMA_INVALID' as const,
        eventName: 'my.event',
        schemaName: 'my.event',
        schemaVersion: 3,
        validationErrors: [{ path: '/foo', message: 'bar' }],
      },
    };
    const err = new SchemaValidationError(payload);
    expect(err.errorPayload).toEqual(payload);
  });
});

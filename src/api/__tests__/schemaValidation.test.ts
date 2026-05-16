// Unit tests for applySchemaValidation + validateReceivedMessage.
//
// All external dependencies (SchemaCatalogClient, SchemaValidator, QueueService)
// are stubbed — no I/O, no HTTP calls.

import { jest } from '@jest/globals';
import {
  applySchemaValidation,
  SchemaValidationError,
  validateReceivedMessage,
} from '../schemaValidation.js';
import type { SchemaCatalogClient, CatalogSchemaResponse } from '../../services/SchemaCatalogClient.js';
import type { SchemaValidator } from '../../services/SchemaValidator.js';
import type { QueueService } from '../../services/QueueService.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function makeClient(
  schema: CatalogSchemaResponse | null = null,
): jest.Mocked<Pick<SchemaCatalogClient, 'getSchema'>> {
  return {
    getSchema: jest.fn<() => Promise<CatalogSchemaResponse | null>>().mockResolvedValue(schema),
  };
}

function makeValidator(valid = true, errors?: Array<{ path: string; message: string }>) {
  return {
    validateEvent: jest.fn<() => { valid: boolean; errors?: Array<{ path: string; message: string }> }>().mockReturnValue(
      valid ? { valid: true } : { valid: false, errors: errors ?? [{ path: '/', message: 'bad' }] },
    ),
  } as unknown as jest.Mocked<Pick<SchemaValidator, 'validateEvent'>>;
}

function makeQueueService() {
  return {
    sendMessage: jest.fn<() => Promise<{ message_id: string; md5_of_message_body: string }>>().mockResolvedValue({
      message_id: 'msg-1',
      md5_of_message_body: 'abc',
    }),
    ensureQueue: jest.fn<() => Promise<{ queue_name: string; created: boolean }>>().mockResolvedValue({
      queue_name: 'test-q-schema-invalid',
      created: true,
    }),
  } as unknown as jest.Mocked<Pick<QueueService, 'sendMessage' | 'ensureQueue'>>;
}

function makeDescriptor(
  validationMode: 'off' | 'warn' | 'strict' = 'strict',
): CatalogSchemaResponse {
  return { name: 'user.signup', version: 1, schema: { type: 'object' }, validationMode };
}

function makeDeps(
  descriptor: CatalogSchemaResponse | null,
  valid: boolean,
  errors?: Array<{ path: string; message: string }>,
) {
  return {
    queueService: makeQueueService() as unknown as QueueService,
    catalogClient: makeClient(descriptor) as unknown as SchemaCatalogClient,
    validator: makeValidator(valid, errors) as unknown as SchemaValidator,
  };
}

// ---------------------------------------------------------------------------

describe('applySchemaValidation', () => {
  const baseCtx = { queueName: 'test-q', request: { queue_name: 'test-q', message_body: '{}' } };

  // ---- pass-through paths --------------------------------------------------

  it('returns null when eventName is absent', async () => {
    const deps = makeDeps(makeDescriptor(), true);
    const result = await applySchemaValidation(deps, baseCtx);
    expect(result).toBeNull();
    expect((deps.catalogClient as any).getSchema).not.toHaveBeenCalled();
  });

  it('returns null when catalog returns null (miss / outage)', async () => {
    const deps = makeDeps(null, true);
    const result = await applySchemaValidation(deps, { ...baseCtx, eventName: 'user.signup' });
    expect(result).toBeNull();
    expect((deps.validator as any).validateEvent).not.toHaveBeenCalled();
  });

  it('returns null when validationMode is off', async () => {
    const deps = makeDeps(makeDescriptor('off'), false);
    const result = await applySchemaValidation(deps, { ...baseCtx, eventName: 'user.signup' });
    expect(result).toBeNull();
    expect((deps.validator as any).validateEvent).not.toHaveBeenCalled();
  });

  it('returns null when validation passes', async () => {
    const deps = makeDeps(makeDescriptor('strict'), true);
    const result = await applySchemaValidation(deps, { ...baseCtx, eventName: 'user.signup' });
    expect(result).toBeNull();
  });

  // ---- strict mode ---------------------------------------------------------

  it('throws SchemaValidationError on strict mode failure', async () => {
    const errors = [{ path: '/name', message: 'required' }];
    const deps = makeDeps(makeDescriptor('strict'), false, errors);
    await expect(
      applySchemaValidation(deps, { ...baseCtx, eventName: 'user.signup' }),
    ).rejects.toBeInstanceOf(SchemaValidationError);
  });

  it('SchemaValidationError carries status 422 and structured body', async () => {
    const deps = makeDeps(makeDescriptor('strict'), false);
    let caught: SchemaValidationError | null = null;
    try {
      await applySchemaValidation(deps, { ...baseCtx, eventName: 'user.signup' });
    } catch (e) {
      caught = e as SchemaValidationError;
    }
    expect(caught!.status).toBe(422);
    expect(caught!.errorPayload.error.code).toBe('SCHEMA_INVALID');
    expect(caught!.errorPayload.error.eventName).toBe('user.signup');
  });

  it('passes schemaVersion to catalogClient.getSchema', async () => {
    const deps = makeDeps(makeDescriptor('off'), true);
    await applySchemaValidation(deps, { ...baseCtx, eventName: 'user.signup', schemaVersion: 3 });
    expect((deps.catalogClient as any).getSchema).toHaveBeenCalledWith('user.signup', 3);
  });

  // ---- warn mode -----------------------------------------------------------

  it('routes to schema-invalid sub-queue on warn mode failure', async () => {
    const deps = makeDeps(makeDescriptor('warn'), false);
    const result = await applySchemaValidation(deps, { ...baseCtx, eventName: 'user.signup' });
    expect(result).not.toBeNull();
    expect((deps.queueService as any).ensureQueue).toHaveBeenCalledWith(
      expect.objectContaining({ queue_name: 'test-q-schema-invalid' }),
    );
    expect((deps.queueService as any).sendMessage).toHaveBeenCalledWith(
      expect.objectContaining({ queue_name: 'test-q-schema-invalid' }),
    );
  });

  it('returns response with schema_warnings on warn mode failure', async () => {
    const errors = [{ path: '/age', message: 'must be number' }];
    const deps = makeDeps(makeDescriptor('warn'), false, errors);
    const result = await applySchemaValidation(deps, { ...baseCtx, eventName: 'user.signup' });
    expect(result!.schema_warnings).toEqual(errors);
    expect(result!.schema_invalid_queue).toBe('test-q-schema-invalid');
  });

  it('returns null on warn mode when validation passes', async () => {
    const deps = makeDeps(makeDescriptor('warn'), true);
    const result = await applySchemaValidation(deps, { ...baseCtx, eventName: 'user.signup' });
    expect(result).toBeNull();
    expect((deps.queueService as any).sendMessage).not.toHaveBeenCalled();
  });

  it('swallows ensureQueue errors (warn mode sub-queue creation failure)', async () => {
    const deps = makeDeps(makeDescriptor('warn'), false);
    (deps.queueService as any).ensureQueue.mockRejectedValueOnce(new Error('quota exceeded'));
    // Should not throw — ensureQueue errors are swallowed
    await expect(
      applySchemaValidation(deps, { ...baseCtx, eventName: 'user.signup' }),
    ).resolves.toBeDefined();
  });
});

// ---------------------------------------------------------------------------

describe('validateReceivedMessage', () => {
  function makeReceiveDeps(
    descriptor: CatalogSchemaResponse | null,
    valid: boolean,
    errors?: Array<{ path: string; message: string }>,
  ) {
    return {
      catalogClient: makeClient(descriptor) as unknown as SchemaCatalogClient,
      validator: makeValidator(valid, errors) as unknown as SchemaValidator,
    };
  }

  const validEnvelope = JSON.stringify({ eventName: 'user.signup', payload: { name: 'Bob' } });

  // ---- skip paths ----------------------------------------------------------

  it('returns skipped:invalid-json for non-JSON body', async () => {
    const deps = makeReceiveDeps(makeDescriptor(), true);
    const result = await validateReceivedMessage(deps, 'not json');
    expect(result.status).toBe('skipped');
    expect((result as any).reason).toBe('invalid-json');
  });

  it('returns skipped:no-event-name when eventName absent from body', async () => {
    const deps = makeReceiveDeps(makeDescriptor(), true);
    const result = await validateReceivedMessage(deps, JSON.stringify({ payload: {} }));
    expect(result.status).toBe('skipped');
    expect((result as any).reason).toBe('no-event-name');
  });

  it('returns skipped:catalog-miss when catalog returns null', async () => {
    const deps = makeReceiveDeps(null, true);
    const result = await validateReceivedMessage(deps, validEnvelope);
    expect(result.status).toBe('skipped');
    expect((result as any).reason).toBe('catalog-miss');
  });

  it('returns skipped:mode-off when validationMode is off', async () => {
    const deps = makeReceiveDeps(makeDescriptor('off'), true);
    const result = await validateReceivedMessage(deps, validEnvelope);
    expect(result.status).toBe('skipped');
    expect((result as any).reason).toBe('mode-off');
  });

  // ---- valid ---------------------------------------------------------------

  it('returns valid for passing schema (strict mode)', async () => {
    const deps = makeReceiveDeps(makeDescriptor('strict'), true);
    const result = await validateReceivedMessage(deps, validEnvelope);
    expect(result.status).toBe('valid');
    expect((result as any).eventName).toBe('user.signup');
    expect((result as any).mode).toBe('strict');
  });

  it('returns valid for passing schema (warn mode)', async () => {
    const deps = makeReceiveDeps(makeDescriptor('warn'), true);
    const result = await validateReceivedMessage(deps, validEnvelope);
    expect(result.status).toBe('valid');
    expect((result as any).mode).toBe('warn');
  });

  // ---- invalid -------------------------------------------------------------

  it('returns invalid for failing schema (strict mode)', async () => {
    const errors = [{ path: '/name', message: 'required' }];
    const deps = makeReceiveDeps(makeDescriptor('strict'), false, errors);
    const result = await validateReceivedMessage(deps, validEnvelope);
    expect(result.status).toBe('invalid');
    expect((result as any).errors).toEqual(errors);
    expect((result as any).mode).toBe('strict');
  });

  it('returns invalid for failing schema (warn mode)', async () => {
    const deps = makeReceiveDeps(makeDescriptor('warn'), false);
    const result = await validateReceivedMessage(deps, validEnvelope);
    expect(result.status).toBe('invalid');
    expect((result as any).mode).toBe('warn');
  });

  it('passes eventName to catalogClient.getSchema without version', async () => {
    const deps = makeReceiveDeps(makeDescriptor('off'), true);
    await validateReceivedMessage(deps, validEnvelope);
    expect((deps.catalogClient as any).getSchema).toHaveBeenCalledWith('user.signup');
  });
});

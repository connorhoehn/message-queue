// Phase 21-c — receive-side schema validation helper. Verifies the
// status states (valid / invalid / skipped reasons) and that the
// helper round-trips through the existing SchemaCatalogClient +
// SchemaValidator interfaces.

import { jest } from '@jest/globals';
import { validateReceivedMessage } from '../schemaValidation.js';
import type { SchemaCatalogClient } from '../../services/SchemaCatalogClient.js';
import type { SchemaValidator } from '../../services/SchemaValidator.js';

function makeDeps(opts: {
  schemaResp?: ReturnType<typeof descriptor> | null | 'reject';
  validateResult?: { valid: boolean; errors?: Array<{ path: string; message: string }> };
}) {
  const catalogClient = {
    getSchema: jest.fn(async () => {
      if (opts.schemaResp === 'reject') throw new Error('catalog down');
      return opts.schemaResp ?? null;
    }),
  } as unknown as SchemaCatalogClient;
  const validator = {
    validateEvent: jest.fn(() => opts.validateResult ?? { valid: true }),
  } as unknown as SchemaValidator;
  return { catalogClient, validator };
}

function descriptor(overrides?: Partial<{ name: string; version: number; validationMode: 'off' | 'warn' | 'strict'; schema: Record<string, unknown> }>) {
  return {
    name: 'order.created',
    version: 3,
    validationMode: 'strict' as const,
    schema: { type: 'object' },
    ...overrides,
  };
}

const validBody = JSON.stringify({
  eventName: 'order.created',
  payload: { orderId: 'o1' },
  metadata: { id: 'm1', producer: 'orders', timestamp: 0 },
});

describe('validateReceivedMessage (wave21-c)', () => {
  it('returns valid when the payload matches the catalog-fetched schema', async () => {
    const deps = makeDeps({ schemaResp: descriptor(), validateResult: { valid: true } });
    const r = await validateReceivedMessage(deps, validBody);
    expect(r).toEqual({
      status: 'valid', eventName: 'order.created', schemaVersion: 3, mode: 'strict',
    });
  });

  it('returns invalid with errors when the payload fails validation', async () => {
    const deps = makeDeps({
      schemaResp: descriptor({ validationMode: 'warn' }),
      validateResult: { valid: false, errors: [{ path: '/orderId', message: 'must be string' }] },
    });
    const r = await validateReceivedMessage(deps, validBody);
    expect(r).toMatchObject({
      status: 'invalid', mode: 'warn', schemaVersion: 3,
      errors: [{ path: '/orderId', message: 'must be string' }],
    });
  });

  it('skips with no-event-name when the body lacks an eventName field', async () => {
    const deps = makeDeps({ schemaResp: descriptor() });
    const r = await validateReceivedMessage(deps, JSON.stringify({ payload: {} }));
    expect(r).toEqual({ status: 'skipped', reason: 'no-event-name' });
    expect(deps.catalogClient.getSchema).not.toHaveBeenCalled();
  });

  it('skips with invalid-json on bodies that do not parse', async () => {
    const deps = makeDeps({ schemaResp: descriptor() });
    const r = await validateReceivedMessage(deps, 'not json');
    expect(r).toEqual({ status: 'skipped', reason: 'invalid-json' });
  });

  it('skips with catalog-miss when the catalog returns null (unknown event)', async () => {
    const deps = makeDeps({ schemaResp: null });
    const r = await validateReceivedMessage(deps, validBody);
    expect(r).toEqual({ status: 'skipped', reason: 'catalog-miss' });
  });

  it('skips with mode-off when the catalog reports validationMode=off', async () => {
    const deps = makeDeps({ schemaResp: descriptor({ validationMode: 'off' }) });
    const r = await validateReceivedMessage(deps, validBody);
    expect(r).toEqual({ status: 'skipped', reason: 'mode-off' });
    // validator should not be invoked
    expect(deps.validator.validateEvent).not.toHaveBeenCalled();
  });
});

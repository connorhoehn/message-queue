// Unit tests for src/api/audit-emit.ts — covers actor-resolution fallback
// chain and the defensive try/catch around `auditLog.log`. These helpers
// were extracted from routes.ts; behavior must match the prior inline
// copies exactly.

import { jest } from '@jest/globals';
import { actorFromRequest, emitAdminAudit } from '../audit-emit.js';
import { auditLog } from '../../services/AuditLog.js';
import type { Request } from 'express';

// Set NODE_ENV to production to avoid pino-pretty dependency, matching
// the convention in sibling api/__tests__/* unit tests.
process.env.NODE_ENV = 'production';

// Helper: build a request shape with arbitrary headers. Audit helpers only
// touch `req.headers`, so a stub object satisfies the Request contract for
// these tests.
function makeReq(headers: Record<string, string | undefined>): Request {
  return { headers } as unknown as Request;
}

describe('audit-emit', () => {
  describe('actorFromRequest', () => {
    it('returns x-client-id when present', () => {
      const req = makeReq({ 'x-client-id': 'client-A' });
      expect(actorFromRequest(req)).toBe('client-A');
    });

    it('falls back to x-api-key when x-client-id is absent', () => {
      const req = makeReq({ 'x-api-key': 'key-B' });
      expect(actorFromRequest(req)).toBe('key-B');
    });

    it("returns 'unknown' when neither header is set", () => {
      const req = makeReq({});
      expect(actorFromRequest(req)).toBe('unknown');
    });

    it('prefers x-client-id over x-api-key when both are present', () => {
      const req = makeReq({
        'x-client-id': 'client-wins',
        'x-api-key': 'key-loses',
      });
      expect(actorFromRequest(req)).toBe('client-wins');
    });

    it('treats an undefined x-client-id as absent and falls back', () => {
      // `req.headers[name]` can be undefined even when the property
      // notionally exists — explicit coverage of the `?? ?? 'unknown'`
      // chain stepping past undefined.
      const req = makeReq({
        'x-client-id': undefined,
        'x-api-key': 'key-only',
      });
      expect(actorFromRequest(req)).toBe('key-only');
    });
  });

  describe('emitAdminAudit', () => {
    let logSpy: jest.SpyInstance;

    beforeEach(() => {
      logSpy = jest.spyOn(auditLog, 'log').mockImplementation(() => {
        /* swallow — we assert on call shape below */
      });
    });

    afterEach(() => {
      logSpy.mockRestore();
    });

    it('invokes auditLog.log with the assembled entry shape', () => {
      const req = makeReq({ 'x-client-id': 'client-Z' });
      emitAdminAudit(req, 'queue.created', 'queue=foo', {
        new_value: { retention: 60 },
      });

      expect(logSpy).toHaveBeenCalledTimes(1);
      expect(logSpy).toHaveBeenCalledWith({
        client_id: 'client-Z',
        operation: 'queue.created',
        target_resource: 'queue=foo',
        new_value: { retention: 60 },
      });
    });

    it('omits old_value/new_value keys when `extra` is not provided', () => {
      const req = makeReq({ 'x-api-key': 'key-only' });
      emitAdminAudit(req, 'queue.deleted', 'queue=bar');

      expect(logSpy).toHaveBeenCalledTimes(1);
      const entry = logSpy.mock.calls[0][0] as Record<string, unknown>;
      expect(entry).toEqual({
        client_id: 'key-only',
        operation: 'queue.deleted',
        target_resource: 'queue=bar',
      });
      expect(Object.prototype.hasOwnProperty.call(entry, 'old_value')).toBe(false);
      expect(Object.prototype.hasOwnProperty.call(entry, 'new_value')).toBe(false);
    });

    it("uses 'unknown' actor when no identity header is present", () => {
      const req = makeReq({});
      emitAdminAudit(req, 'queue.purged', 'queue=baz');

      expect(logSpy).toHaveBeenCalledWith(
        expect.objectContaining({ client_id: 'unknown' }),
      );
    });

    it('passes through both old_value and new_value when given', () => {
      const req = makeReq({ 'x-client-id': 'editor' });
      emitAdminAudit(req, 'queue.attributes.changed', 'queue=q1', {
        old_value: { vis: 30 },
        new_value: { vis: 60 },
      });

      expect(logSpy).toHaveBeenCalledWith({
        client_id: 'editor',
        operation: 'queue.attributes.changed',
        target_resource: 'queue=q1',
        old_value: { vis: 30 },
        new_value: { vis: 60 },
      });
    });

    it('swallows a synchronous throw from auditLog.log without re-throwing', () => {
      // Defensive contract: admin handlers must never fail because the
      // audit backend is wedged. Verifying logger.warn is intentionally
      // skipped — the module-level logger is Proxy-wrapped (OTEL
      // trace-context enrichment) which makes spying brittle. The
      // user-facing guarantee is "does not throw" + "log was attempted",
      // and both are verified here.
      const boom = new Error('audit backend wedged');
      logSpy.mockImplementation(() => {
        throw boom;
      });

      const req = makeReq({ 'x-client-id': 'client-Q' });

      expect(() =>
        emitAdminAudit(req, 'schema.set', 'queue=q1', { new_value: { v: 1 } }),
      ).not.toThrow();

      // auditLog.log was actually attempted (and threw); the catch
      // swallowed the throw rather than propagating it.
      expect(logSpy).toHaveBeenCalledTimes(1);
      expect(logSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          operation: 'schema.set',
          target_resource: 'queue=q1',
          client_id: 'client-Q',
          new_value: { v: 1 },
        }),
      );
    });
  });
});

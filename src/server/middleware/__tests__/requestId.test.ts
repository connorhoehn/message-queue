// Direct unit coverage for requestIdMiddleware — the X-Request-ID
// generator/propagator that gates log + trace correlation across every
// HTTP request flowing through the service.
//
// Cross-repo contract: event-catalog's DurableTransport and platform-api's
// outbox-drainer send X-Request-ID on every call so trace chains stitch
// MQ to its callers. If this middleware silently regresses (e.g. drops
// the inbound header or stops setting the response header), trace
// correlation breaks across the platform with no test signal — hence
// this direct coverage.

import { jest } from '@jest/globals';
import type { Request, Response, NextFunction } from 'express';
import { requestIdMiddleware } from '../requestId.js';

const UUID_V4_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function makeReq(headers: Record<string, string | undefined> = {}): Request {
  return { headers } as unknown as Request;
}

function makeRes(): { res: Response; setHeader: jest.Mock } {
  const setHeader = jest.fn();
  const res = { setHeader } as unknown as Response;
  return { res, setHeader };
}

describe('requestIdMiddleware', () => {
  it('propagates an existing X-Request-ID header from the request', () => {
    const incoming = 'caller-supplied-id-abc-123';
    const req = makeReq({ 'x-request-id': incoming });
    const { res, setHeader } = makeRes();
    const next = jest.fn() as unknown as NextFunction;

    requestIdMiddleware(req, res, next);

    expect(req.requestId).toBe(incoming);
    expect(setHeader).toHaveBeenCalledWith('X-Request-ID', incoming);
    expect(next).toHaveBeenCalledTimes(1);
  });

  it('generates a UUIDv4 when no X-Request-ID header is supplied', () => {
    const req = makeReq({});
    const { res, setHeader } = makeRes();
    const next = jest.fn() as unknown as NextFunction;

    requestIdMiddleware(req, res, next);

    expect(req.requestId).toMatch(UUID_V4_REGEX);
    expect(setHeader).toHaveBeenCalledTimes(1);
    const [headerName, headerValue] = setHeader.mock.calls[0]!;
    expect(headerName).toBe('X-Request-ID');
    expect(headerValue).toBe(req.requestId);
    expect(next).toHaveBeenCalledTimes(1);
  });

  it('treats an empty-string X-Request-ID header as absent and generates a UUID', () => {
    // Pins current behavior: `'' || uuidv4()` short-circuits to UUID.
    // An empty header is almost certainly a misconfigured caller; we
    // would rather mint a fresh ID than store '' as a correlation key.
    const req = makeReq({ 'x-request-id': '' });
    const { res, setHeader } = makeRes();
    const next = jest.fn() as unknown as NextFunction;

    requestIdMiddleware(req, res, next);

    expect(req.requestId).toMatch(UUID_V4_REGEX);
    expect(setHeader).toHaveBeenCalledWith('X-Request-ID', req.requestId);
    expect(next).toHaveBeenCalledTimes(1);
  });

  it('generates a distinct UUID on each invocation', () => {
    const next = jest.fn() as unknown as NextFunction;

    const req1 = makeReq({});
    const { res: res1 } = makeRes();
    requestIdMiddleware(req1, res1, next);

    const req2 = makeReq({});
    const { res: res2 } = makeRes();
    requestIdMiddleware(req2, res2, next);

    expect(req1.requestId).toMatch(UUID_V4_REGEX);
    expect(req2.requestId).toMatch(UUID_V4_REGEX);
    expect(req1.requestId).not.toBe(req2.requestId);
  });

  it('always invokes next() exactly once even when the header is present', () => {
    const req = makeReq({ 'x-request-id': 'x' });
    const { res } = makeRes();
    const next = jest.fn() as unknown as NextFunction;

    requestIdMiddleware(req, res, next);

    expect(next).toHaveBeenCalledTimes(1);
    expect(next).toHaveBeenCalledWith();
  });

  it('does not mutate the request headers object', () => {
    const headers = { 'x-request-id': 'preserved' };
    const req = makeReq(headers);
    const { res } = makeRes();
    const next = jest.fn() as unknown as NextFunction;

    requestIdMiddleware(req, res, next);

    expect(headers).toEqual({ 'x-request-id': 'preserved' });
  });
});

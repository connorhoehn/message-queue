// Unit tests for forwardingMiddleware

import { createForwardingMiddleware } from '../forwardingMiddleware.js';
import type { Request, Response, NextFunction } from 'express';

// Set NODE_ENV to production to avoid pino-pretty dependency
process.env.NODE_ENV = 'production';

// Minimal mock factory
const createMock = () => {
  const calls: any[][] = [];
  const fn: any = (...args: any[]) => {
    calls.push(args);
    return typeof fn._factory === 'function' ? fn._factory(...args) : fn._returnValue;
  };
  fn.mock = { calls };
  fn._returnValue = undefined;
  fn._factory = undefined;
  fn.mockResolvedValue = (val: any) => {
    fn._returnValue = undefined;
    fn._factory = () => Promise.resolve(val);
    return fn;
  };
  fn.mockRejectedValue = (err: any) => {
    fn._returnValue = undefined;
    fn._factory = () => Promise.reject(err);
    return fn;
  };
  fn.mockReturnValue = (val: any) => {
    fn._factory = undefined;
    fn._returnValue = val;
    return fn;
  };
  fn.mockImplementation = (impl: (...args: any[]) => any) => {
    fn._factory = impl;
    return fn;
  };
  return fn;
};

function makeMockQueueService(overrides: Record<string, any> = {}) {
  return {
    ownsQueue: createMock(),
    getQueueOwner: createMock(),
    executeOrForward: createMock(),
    ...overrides,
  };
}

function makeMockRes() {
  const statusMock = createMock();
  const jsonMock = createMock();
  const res: any = {
    status: statusMock,
    json: jsonMock,
    _statusCode: undefined as number | undefined,
    _jsonBody: undefined as any,
  };
  statusMock.mockImplementation((code: number) => {
    res._statusCode = code;
    return res; // chainable
  });
  jsonMock.mockImplementation((body: any) => {
    res._jsonBody = body;
    return res;
  });
  return res;
}

function makeMockReq(overrides: Partial<Request> = {}): Request {
  return {
    params: {},
    body: {},
    query: {},
    method: 'GET',
    path: '/',
    ...overrides,
  } as unknown as Request;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('createForwardingMiddleware', () => {
  let nextCalled: boolean;
  let next: NextFunction;

  beforeEach(() => {
    nextCalled = false;
    next = (() => { nextCalled = true; }) as unknown as NextFunction;
  });

  // -------------------------------------------------------------------------
  // No queue name in request
  // -------------------------------------------------------------------------
  describe('when no queueName in request', () => {
    it('calls next() when params and body have no queue name', async () => {
      const queueService = makeMockQueueService();
      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({ params: {}, body: {} });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(nextCalled).toBe(true);
    });

    it('calls next() when body has queue_name but params is empty (uses body)', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(true);
      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({ params: {}, body: { queue_name: 'my-queue' } });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(nextCalled).toBe(true);
    });
  });

  // -------------------------------------------------------------------------
  // Happy path: this node owns the queue
  // -------------------------------------------------------------------------
  describe('when owning node handles request locally', () => {
    it('calls next() when queueService.ownsQueue returns true', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(true);
      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({ params: { queueName: 'test-queue' }, method: 'POST', path: '/queues/test-queue/messages' });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(nextCalled).toBe(true);
      expect(queueService.ownsQueue.mock.calls.length).toBe(1);
      expect(queueService.ownsQueue.mock.calls[0][0]).toBe('test-queue');
    });

    it('does not call executeOrForward when owning the queue', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(true);
      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({ params: { queueName: 'q1' }, method: 'GET', path: '/queues/q1/messages' });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(queueService.executeOrForward.mock.calls.length).toBe(0);
    });
  });

  // -------------------------------------------------------------------------
  // No owner found → 503
  // -------------------------------------------------------------------------
  describe('when no owner found for queue', () => {
    it('returns 503 with error message when getQueueOwner returns null', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(false);
      queueService.getQueueOwner.mockReturnValue(null);
      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({ params: { queueName: 'orphan-queue' }, method: 'GET', path: '/queues/orphan-queue/messages' });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(nextCalled).toBe(false);
      expect(res._statusCode).toBe(503);
      expect(res._jsonBody.error).toMatch(/No owner found for queue orphan-queue/);
      expect(res._jsonBody.queue_name).toBe('orphan-queue');
    });

    it('returns 503 when getQueueOwner returns undefined', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(false);
      queueService.getQueueOwner.mockReturnValue(undefined);
      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({ params: { queueName: 'lost-queue' }, method: 'POST', path: '/queues/lost-queue/messages' });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(res._statusCode).toBe(503);
    });
  });

  // -------------------------------------------------------------------------
  // Happy path: forward to owner node
  // -------------------------------------------------------------------------
  describe('happy path forwarding to owner node', () => {
    it('returns 200 with forwarded response on success', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(false);
      queueService.getQueueOwner.mockReturnValue('node-2');
      const forwardedResponse = { message_id: 'msg-123', status: 'sent' };
      queueService.executeOrForward.mockResolvedValue(forwardedResponse);

      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({
        params: { queueName: 'remote-queue' },
        body: { message_body: 'hello' },
        method: 'POST',
        path: '/queues/remote-queue/messages',
      });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(nextCalled).toBe(false);
      expect(res._statusCode).toBe(200);
      expect(res._jsonBody).toEqual(forwardedResponse);
    });

    it('invokes executeOrForward with correct queue name and operation', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(false);
      queueService.getQueueOwner.mockReturnValue('node-2');
      queueService.executeOrForward.mockResolvedValue({ messages: [] });

      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({
        params: { queueName: 'my-queue' },
        body: {},
        method: 'GET',
        path: '/queues/my-queue/messages',
      });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(queueService.executeOrForward.mock.calls.length).toBe(1);
      const [calledQueue, calledOp] = queueService.executeOrForward.mock.calls[0];
      expect(calledQueue).toBe('my-queue');
      expect(calledOp).toBe('receiveMessage');
    });

    it('merges body and query params into forwarded payload', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(false);
      queueService.getQueueOwner.mockReturnValue('node-3');
      queueService.executeOrForward.mockResolvedValue({ ok: true });

      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({
        params: { queueName: 'payload-queue' },
        body: { message_body: 'test-body', attribute_a: 'val-a' },
        query: { max_messages: '5' } as any,
        method: 'POST',
        path: '/queues/payload-queue/messages',
      });
      const res = makeMockRes();

      await middleware(req, res, next);

      const [, , payload] = queueService.executeOrForward.mock.calls[0];
      expect(payload.message_body).toBe('test-body');
      expect(payload.attribute_a).toBe('val-a');
      expect(payload.max_messages).toBe('5');
      expect(payload.queue_name).toBe('payload-queue');
    });
  });

  // -------------------------------------------------------------------------
  // Operation routing
  // -------------------------------------------------------------------------
  describe('getOperationFromRoute', () => {
    const cases: Array<{ method: string; path: string; expectedOp: string }> = [
      { method: 'POST',   path: '/queues/q/messages',            expectedOp: 'sendMessage' },
      { method: 'GET',    path: '/queues/q/messages',            expectedOp: 'receiveMessage' },
      { method: 'DELETE', path: '/queues/q/messages/msg-1',      expectedOp: 'deleteMessage' },
      { method: 'PATCH',  path: '/queues/q/messages/msg-1/visibility', expectedOp: 'changeMessageVisibility' },
      { method: 'GET',    path: '/queues/q/attributes',          expectedOp: 'getQueueAttributes' },
      { method: 'DELETE', path: '/queues/q/purge',               expectedOp: 'purgeQueue' },
    ];

    for (const { method, path, expectedOp } of cases) {
      it(`maps ${method} ${path} → ${expectedOp}`, async () => {
        const queueService = makeMockQueueService();
        queueService.ownsQueue.mockReturnValue(false);
        queueService.getQueueOwner.mockReturnValue('node-2');
        queueService.executeOrForward.mockResolvedValue({ result: true });

        const middleware = createForwardingMiddleware(queueService as any);

        const req = makeMockReq({ params: { queueName: 'q' }, body: {}, method, path });
        const res = makeMockRes();

        await middleware(req, res, next);

        expect(queueService.executeOrForward.mock.calls.length).toBe(1);
        const [, calledOp] = queueService.executeOrForward.mock.calls[0];
        expect(calledOp).toBe(expectedOp);
      });
    }

    it('returns 500 when operation cannot be determined', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(false);
      queueService.getQueueOwner.mockReturnValue('node-2');
      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({ params: { queueName: 'q' }, method: 'PUT', path: '/queues/q/unknown' });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(res._statusCode).toBe(500);
      expect(res._jsonBody.error).toMatch(/Could not determine operation/);
    });
  });

  // -------------------------------------------------------------------------
  // Upstream error propagation
  // -------------------------------------------------------------------------
  describe('upstream error handling', () => {
    it('returns 500 when executeOrForward throws an Error', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(false);
      queueService.getQueueOwner.mockReturnValue('node-2');
      queueService.executeOrForward.mockRejectedValue(new Error('Connection refused'));

      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({ params: { queueName: 'err-queue' }, method: 'POST', path: '/queues/err-queue/messages' });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(nextCalled).toBe(false);
      expect(res._statusCode).toBe(500);
      expect(res._jsonBody.error).toBe('Request forwarding failed');
      expect(res._jsonBody.message).toBe('Connection refused');
    });

    it('returns 500 with "Unknown error" when executeOrForward throws a non-Error', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(false);
      queueService.getQueueOwner.mockReturnValue('node-2');
      queueService.executeOrForward.mockRejectedValue('string-error');

      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({ params: { queueName: 'err-queue' }, method: 'POST', path: '/queues/err-queue/messages' });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(res._statusCode).toBe(500);
      expect(res._jsonBody.message).toBe('Unknown error');
    });

    it('handles upstream timeout gracefully', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(false);
      queueService.getQueueOwner.mockReturnValue('node-2');
      queueService.executeOrForward.mockRejectedValue(new Error('Request timed out'));

      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({ params: { queueName: 'slow-queue' }, method: 'POST', path: '/queues/slow-queue/messages' });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(res._statusCode).toBe(500);
      expect(res._jsonBody.error).toBe('Request forwarding failed');
      expect(res._jsonBody.message).toContain('timed out');
    });
  });

  // -------------------------------------------------------------------------
  // Queue name resolution
  // -------------------------------------------------------------------------
  describe('queue name resolution', () => {
    it('prefers req.params.queueName over req.body.queue_name', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(true);
      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({
        params: { queueName: 'param-queue' },
        body: { queue_name: 'body-queue' },
        method: 'GET',
        path: '/queues/param-queue/messages',
      });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(queueService.ownsQueue.mock.calls[0][0]).toBe('param-queue');
    });

    it('falls back to body.queue_name when params.queueName absent', async () => {
      const queueService = makeMockQueueService();
      queueService.ownsQueue.mockReturnValue(true);
      const middleware = createForwardingMiddleware(queueService as any);

      const req = makeMockReq({
        params: {},
        body: { queue_name: 'body-queue' },
        method: 'POST',
        path: '/messages',
      });
      const res = makeMockRes();

      await middleware(req, res, next);

      expect(queueService.ownsQueue.mock.calls[0][0]).toBe('body-queue');
    });
  });
});

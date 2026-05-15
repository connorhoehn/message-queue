// Unit tests for EndpointRateLimiter

import { EndpointRateLimiter } from '../endpointRateLimiter.js';
import type { Request, Response, NextFunction } from 'express';

// Set NODE_ENV to production to avoid pino-pretty dependency
process.env.NODE_ENV = 'production';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function makeMockRes() {
  const res: any = {
    _statusCode: undefined as number | undefined,
    _headers: {} as Record<string, string>,
    _jsonBody: undefined as any,
  };
  res.status = (code: number) => { res._statusCode = code; return res; };
  res.header = (name: string, val: string) => { res._headers[name] = val; return res; };
  res.json = (body: any) => { res._jsonBody = body; return res; };
  return res as Response;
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

function makeNext(): { fn: NextFunction; called: boolean; callCount: number } {
  const state = { fn: null as any, called: false, callCount: 0 };
  state.fn = () => { state.called = true; state.callCount++; };
  return state;
}

/** Inject a fake quotaManager that always allows. */
function injectAllowingQuotaManager(limiter: EndpointRateLimiter) {
  (limiter as any).quotaManager = {
    setQuota: async () => {},
    checkProduce: async () => ({ allowed: true }),
    checkConsume: async () => ({ allowed: true }),
  };
}

/** Inject a fake quotaManager that always denies with a retry hint. */
function injectDenyingQuotaManager(limiter: EndpointRateLimiter, retryAfterMs = 500) {
  (limiter as any).quotaManager = {
    setQuota: async () => {},
    checkProduce: async () => ({ allowed: false, retryAfterMs }),
    checkConsume: async () => ({ allowed: false, retryAfterMs }),
  };
}

// ---------------------------------------------------------------------------
// limitSend
// ---------------------------------------------------------------------------

describe('EndpointRateLimiter — limitSend()', () => {
  it('calls next() when sendRateLimit is not configured', async () => {
    const limiter = new EndpointRateLimiter({});
    const middleware = limiter.limitSend();
    const next = makeNext();
    const res = makeMockRes();

    await middleware(makeMockReq(), res, next.fn);

    expect(next.called).toBe(true);
  });

  it('calls next() when sendRateLimit is configured and request is allowed', async () => {
    const limiter = new EndpointRateLimiter({ sendRateLimit: 100 });
    injectAllowingQuotaManager(limiter);

    const middleware = limiter.limitSend();
    const next = makeNext();
    const res = makeMockRes();

    await middleware(makeMockReq({ body: { message_body: 'hello' } }), res, next.fn);

    expect(next.called).toBe(true);
  });

  it('returns 429 when quota manager denies the request', async () => {
    const limiter = new EndpointRateLimiter({ sendRateLimit: 1 });
    injectDenyingQuotaManager(limiter, 500);

    const middleware = limiter.limitSend();
    const next = makeNext();
    const res = makeMockRes();

    await middleware(makeMockReq({ body: { message_body: 'hello' } }), res, next.fn);

    expect(next.called).toBe(false);
    expect((res as any)._statusCode).toBe(429);
    expect((res as any)._jsonBody.error).toBe('Too Many Requests');
    expect((res as any)._headers['Retry-After']).toBeTruthy();
  });

  it('sets Retry-After header rounded up to seconds', async () => {
    const limiter = new EndpointRateLimiter({ sendRateLimit: 1 });
    injectDenyingQuotaManager(limiter, 1500); // 1500ms → ceil(1500/1000) = 2

    const middleware = limiter.limitSend();
    const next = makeNext();
    const res = makeMockRes();

    await middleware(makeMockReq({ body: { message_body: 'x' } }), res, next.fn);

    expect((res as any)._headers['Retry-After']).toBe('2');
    expect((res as any)._jsonBody.retryAfterSeconds).toBe(2);
  });

  it('defaults Retry-After to 1 when retryAfterMs is undefined', async () => {
    const limiter = new EndpointRateLimiter({ sendRateLimit: 1 });
    (limiter as any).quotaManager = {
      setQuota: async () => {},
      checkProduce: async () => ({ allowed: false }), // no retryAfterMs
      checkConsume: async () => ({ allowed: false }),
    };

    const middleware = limiter.limitSend();
    const next = makeNext();
    const res = makeMockRes();

    await middleware(makeMockReq({ body: { message_body: 'x' } }), res, next.fn);

    expect((res as any)._headers['Retry-After']).toBe('1');
  });

  it('extracts message count from batch messages array', async () => {
    const limiter = new EndpointRateLimiter({ sendRateLimit: 100 });
    const checkProduceCalls: Array<[string, number]> = [];
    (limiter as any).quotaManager = {
      setQuota: async () => {},
      checkProduce: async (id: string, count: number) => {
        checkProduceCalls.push([id, count]);
        return { allowed: true };
      },
      checkConsume: async () => ({ allowed: true }),
    };

    const middleware = limiter.limitSend();
    const next = makeNext();
    const res = makeMockRes();

    const req = makeMockReq({
      body: { messages: [{ body: 'a' }, { body: 'b' }, { body: 'c' }] },
    });

    await middleware(req, res, next.fn);

    expect(next.called).toBe(true);
    expect(checkProduceCalls.length).toBe(1);
    expect(checkProduceCalls[0][1]).toBe(3); // 3 messages in batch
  });

  it('counts single message as 1 when body.messages is absent', async () => {
    const limiter = new EndpointRateLimiter({ sendRateLimit: 100 });
    const checkProduceCalls: Array<[string, number]> = [];
    (limiter as any).quotaManager = {
      setQuota: async () => {},
      checkProduce: async (id: string, count: number) => {
        checkProduceCalls.push([id, count]);
        return { allowed: true };
      },
      checkConsume: async () => ({ allowed: true }),
    };

    const middleware = limiter.limitSend();
    const next = makeNext();
    const res = makeMockRes();

    await middleware(makeMockReq({ body: { message_body: 'single' } }), res, next.fn);

    expect(checkProduceCalls[0][1]).toBe(1);
  });

  it('applies rate limit using endpoint:send identity key', async () => {
    const limiter = new EndpointRateLimiter({ sendRateLimit: 5 });
    const checkProduceCalls: Array<[string, number]> = [];
    (limiter as any).quotaManager = {
      setQuota: async () => {},
      checkProduce: async (id: string, count: number) => {
        checkProduceCalls.push([id, count]);
        return { allowed: true };
      },
      checkConsume: async () => ({ allowed: true }),
    };

    const middleware = limiter.limitSend();
    const next = makeNext();

    await middleware(makeMockReq(), makeMockRes(), next.fn);

    expect(checkProduceCalls[0][0]).toBe('endpoint:send');
  });

  it('allows multiple requests up to burst capacity', async () => {
    // Real InMemoryQuotaManager but configured correctly (not using produceRatePerSecond)
    // — directly wire the quota manager to use correct field names.
    const limiter = new EndpointRateLimiter({ sendRateLimit: 5 });
    // Replace with a real quota manager wired correctly
    const { InMemoryQuotaManager } = await import('distributed-core/messaging-queue');
    const qm = new InMemoryQuotaManager();
    await qm.setQuota('endpoint:send', { produceMsgsPerSec: 5, produceBurst: 5 });
    (limiter as any).quotaManager = qm;

    const middleware = limiter.limitSend();

    // 5 requests should pass (burst = 5)
    for (let i = 0; i < 5; i++) {
      const next = makeNext();
      const res = makeMockRes();
      await middleware(makeMockReq({ body: { message_body: `msg-${i}` } }), res, next.fn);
      expect(next.called).toBe(true);
    }

    // 6th request should be denied
    const next = makeNext();
    const res = makeMockRes();
    await middleware(makeMockReq({ body: { message_body: 'overflow' } }), res, next.fn);
    expect(next.called).toBe(false);
    expect((res as any)._statusCode).toBe(429);
  });
});

// ---------------------------------------------------------------------------
// limitReceive
// ---------------------------------------------------------------------------

describe('EndpointRateLimiter — limitReceive()', () => {
  it('calls next() when receiveRateLimit is not configured', async () => {
    const limiter = new EndpointRateLimiter({});
    const middleware = limiter.limitReceive();
    const next = makeNext();

    await middleware(makeMockReq(), makeMockRes(), next.fn);

    expect(next.called).toBe(true);
  });

  it('calls next() when receiveRateLimit is configured and allowed', async () => {
    const limiter = new EndpointRateLimiter({ receiveRateLimit: 50 });
    injectAllowingQuotaManager(limiter);

    const middleware = limiter.limitReceive();
    const next = makeNext();

    await middleware(makeMockReq(), makeMockRes(), next.fn);

    expect(next.called).toBe(true);
  });

  it('returns 429 when receive quota is exceeded', async () => {
    const limiter = new EndpointRateLimiter({ receiveRateLimit: 1 });
    injectDenyingQuotaManager(limiter, 300);

    const middleware = limiter.limitReceive();
    const next = makeNext();
    const res = makeMockRes();

    await middleware(makeMockReq(), res, next.fn);

    expect(next.called).toBe(false);
    expect((res as any)._statusCode).toBe(429);
    expect((res as any)._jsonBody.error).toBe('Too Many Requests');
    expect((res as any)._jsonBody.message).toMatch(/receive rate limit/i);
  });

  it('applies rate limit using endpoint:receive identity key', async () => {
    const limiter = new EndpointRateLimiter({ receiveRateLimit: 5 });
    const checkConsumeCalls: Array<[string, number]> = [];
    (limiter as any).quotaManager = {
      setQuota: async () => {},
      checkProduce: async () => ({ allowed: true }),
      checkConsume: async (id: string, count: number) => {
        checkConsumeCalls.push([id, count]);
        return { allowed: true };
      },
    };

    const middleware = limiter.limitReceive();
    await middleware(makeMockReq(), makeMockRes(), makeNext().fn);

    expect(checkConsumeCalls[0][0]).toBe('endpoint:receive');
    expect(checkConsumeCalls[0][1]).toBe(1);
  });

  it('allows multiple requests within burst window then denies on overflow', async () => {
    const limiter = new EndpointRateLimiter({ receiveRateLimit: 3 });
    const { InMemoryQuotaManager } = await import('distributed-core/messaging-queue');
    const qm = new InMemoryQuotaManager();
    await qm.setQuota('endpoint:receive', { consumeMsgsPerSec: 3, consumeBurst: 3 });
    (limiter as any).quotaManager = qm;

    const middleware = limiter.limitReceive();

    for (let i = 0; i < 3; i++) {
      const next = makeNext();
      await middleware(makeMockReq(), makeMockRes(), next.fn);
      expect(next.called).toBe(true);
    }

    const next = makeNext();
    const res = makeMockRes();
    await middleware(makeMockReq(), res, next.fn);
    expect(next.called).toBe(false);
    expect((res as any)._statusCode).toBe(429);
  });
});

// ---------------------------------------------------------------------------
// limitAdmin
// ---------------------------------------------------------------------------

describe('EndpointRateLimiter — limitAdmin()', () => {
  it('calls next() when adminRateLimit is not configured', async () => {
    const limiter = new EndpointRateLimiter({});
    const middleware = limiter.limitAdmin();
    const next = makeNext();

    await middleware(makeMockReq(), makeMockRes(), next.fn);

    expect(next.called).toBe(true);
  });

  it('calls next() when adminRateLimit is configured and allowed', async () => {
    const limiter = new EndpointRateLimiter({ adminRateLimit: 10 });
    injectAllowingQuotaManager(limiter);

    const middleware = limiter.limitAdmin();
    const next = makeNext();

    await middleware(makeMockReq(), makeMockRes(), next.fn);

    expect(next.called).toBe(true);
  });

  it('returns 429 when admin quota is exceeded', async () => {
    const limiter = new EndpointRateLimiter({ adminRateLimit: 1 });
    injectDenyingQuotaManager(limiter, 800);

    const middleware = limiter.limitAdmin();
    const next = makeNext();
    const res = makeMockRes();

    await middleware(makeMockReq(), res, next.fn);

    expect(next.called).toBe(false);
    expect((res as any)._statusCode).toBe(429);
    expect((res as any)._jsonBody.message).toMatch(/admin rate limit/i);
    expect((res as any)._headers['Retry-After']).toBe('1');
  });

  it('applies rate limit using endpoint:admin identity key', async () => {
    const limiter = new EndpointRateLimiter({ adminRateLimit: 10 });
    const checkConsumeCalls: Array<[string, number]> = [];
    (limiter as any).quotaManager = {
      setQuota: async () => {},
      checkProduce: async () => ({ allowed: true }),
      checkConsume: async (id: string, count: number) => {
        checkConsumeCalls.push([id, count]);
        return { allowed: true };
      },
    };

    const middleware = limiter.limitAdmin();
    await middleware(makeMockReq(), makeMockRes(), makeNext().fn);

    expect(checkConsumeCalls[0][0]).toBe('endpoint:admin');
  });
});

// ---------------------------------------------------------------------------
// Per-endpoint isolation (send vs receive vs admin operate independently)
// ---------------------------------------------------------------------------

describe('per-endpoint isolation', () => {
  it('send and receive limits operate on separate quotas', async () => {
    const limiter = new EndpointRateLimiter({ sendRateLimit: 2, receiveRateLimit: 2 });
    const { InMemoryQuotaManager } = await import('distributed-core/messaging-queue');
    const qm = new InMemoryQuotaManager();
    await qm.setQuota('endpoint:send', { produceMsgsPerSec: 2, produceBurst: 2 });
    await qm.setQuota('endpoint:receive', { consumeMsgsPerSec: 2, consumeBurst: 2 });
    (limiter as any).quotaManager = qm;

    const sendMiddleware = limiter.limitSend();
    const receiveMiddleware = limiter.limitReceive();

    // Exhaust the send quota
    for (let i = 0; i < 2; i++) {
      const next = makeNext();
      await sendMiddleware(makeMockReq({ body: { message_body: 'm' } }), makeMockRes(), next.fn);
      expect(next.called).toBe(true);
    }

    // Send should now be denied
    const sendNext = makeNext();
    const sendRes = makeMockRes();
    await sendMiddleware(makeMockReq({ body: { message_body: 'm' } }), sendRes, sendNext.fn);
    expect(sendNext.called).toBe(false);
    expect((sendRes as any)._statusCode).toBe(429);

    // Receive should still be allowed (separate quota)
    const receiveNext = makeNext();
    await receiveMiddleware(makeMockReq(), makeMockRes(), receiveNext.fn);
    expect(receiveNext.called).toBe(true);
  });

  it('all three limiters can operate simultaneously without interference', async () => {
    const limiter = new EndpointRateLimiter({
      sendRateLimit: 5,
      receiveRateLimit: 5,
      adminRateLimit: 5,
    });
    injectAllowingQuotaManager(limiter);

    const sendNext = makeNext();
    const receiveNext = makeNext();
    const adminNext = makeNext();

    await limiter.limitSend()(makeMockReq({ body: { message_body: 'x' } }), makeMockRes(), sendNext.fn);
    await limiter.limitReceive()(makeMockReq(), makeMockRes(), receiveNext.fn);
    await limiter.limitAdmin()(makeMockReq(), makeMockRes(), adminNext.fn);

    expect(sendNext.called).toBe(true);
    expect(receiveNext.called).toBe(true);
    expect(adminNext.called).toBe(true);
  });
});

// ---------------------------------------------------------------------------
// Rate window reset (using real InMemoryQuotaManager with controlled clock)
// ---------------------------------------------------------------------------

describe('rate limit window reset', () => {
  it('allows requests again after token bucket refills', async () => {
    let fakeNow = 0;
    const { InMemoryQuotaManager } = await import('distributed-core/messaging-queue');
    const qm = new InMemoryQuotaManager({ now: () => fakeNow });
    // 1 msg/sec, burst 1
    await qm.setQuota('endpoint:send', { produceMsgsPerSec: 1, produceBurst: 1 });

    const limiter = new EndpointRateLimiter({ sendRateLimit: 1 });
    (limiter as any).quotaManager = qm;

    const sendMiddleware = limiter.limitSend();

    // First request at t=0 — should pass
    const next1 = makeNext();
    await sendMiddleware(makeMockReq({ body: { message_body: 'm' } }), makeMockRes(), next1.fn);
    expect(next1.called).toBe(true);

    // Second request immediately — should be denied
    const next2 = makeNext();
    const res2 = makeMockRes();
    await sendMiddleware(makeMockReq({ body: { message_body: 'm' } }), res2, next2.fn);
    expect(next2.called).toBe(false);
    expect((res2 as any)._statusCode).toBe(429);

    // Advance clock by 1 second — token should be refilled
    fakeNow = 1000;

    // Third request should pass again
    const next3 = makeNext();
    await sendMiddleware(makeMockReq({ body: { message_body: 'm' } }), makeMockRes(), next3.fn);
    expect(next3.called).toBe(true);
  });

  it('does not reset tokens before window expires', async () => {
    let fakeNow = 0;
    const { InMemoryQuotaManager } = await import('distributed-core/messaging-queue');
    const qm = new InMemoryQuotaManager({ now: () => fakeNow });
    // 2 msg/sec, burst 2
    await qm.setQuota('endpoint:send', { produceMsgsPerSec: 2, produceBurst: 2 });

    const limiter = new EndpointRateLimiter({ sendRateLimit: 2 });
    (limiter as any).quotaManager = qm;

    const sendMiddleware = limiter.limitSend();

    // Exhaust the 2 tokens at t=0
    for (let i = 0; i < 2; i++) {
      const next = makeNext();
      await sendMiddleware(makeMockReq({ body: { message_body: 'm' } }), makeMockRes(), next.fn);
      expect(next.called).toBe(true);
    }

    // Advance only 250ms — only 0.5 tokens refilled, still not enough for 1 msg
    fakeNow = 250;

    const nextDenied = makeNext();
    const resDenied = makeMockRes();
    await sendMiddleware(makeMockReq({ body: { message_body: 'm' } }), resDenied, nextDenied.fn);
    expect(nextDenied.called).toBe(false);
    expect((resDenied as any)._statusCode).toBe(429);
  });
});

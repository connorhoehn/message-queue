// Direct unit coverage for BackpressureError — the P5.3 HTTP 429
// signal that gates jittered-retry backoff in event-catalog's
// DurableTransport and platform-api's outbox-drainer.
//
// Cross-repo contract: `.agent/EVENT-CATALOG-HANDOFFS-2026-05-18.md`
// (Handoff 3). Consumers branch on `.status === 429` and read
// `.retryAfterSeconds` for the next-attempt delay. A silent change to
// any of these fields breaks consumer retry behavior without surfacing
// in MQ's own tests — hence direct coverage here.
//
// Previously exercised only incidentally by QueueService integration
// tests that construct the error but do not assert its shape.
//
// NOTE: BackpressureError sibling-tests `QueueDepthExceededError`
// have a dedicated suite at `src/__tests__/queue-instance-edge-cases.test.ts`.

import { BackpressureError } from '../BackpressureError.js';

describe('BackpressureError', () => {
  const baseOpts = {
    queueName: 'orders-prod',
    observedDepth: 1024,
    threshold: 1000,
    retryAfterSeconds: 7,
  };

  it('is an instance of Error so framework try/catch + Express error handlers see it', () => {
    const err = new BackpressureError(baseOpts);
    expect(err).toBeInstanceOf(Error);
    expect(err).toBeInstanceOf(BackpressureError);
  });

  it('sets status to 429 so the route layer translates it to HTTP 429', () => {
    const err = new BackpressureError(baseOpts);
    expect(err.status).toBe(429);
  });

  it('sets name to "BackpressureError" so error-handler discriminators can branch on it', () => {
    const err = new BackpressureError(baseOpts);
    expect(err.name).toBe('BackpressureError');
  });

  it('captures all four contract fields verbatim from the constructor', () => {
    const err = new BackpressureError(baseOpts);
    expect(err.queueName).toBe('orders-prod');
    expect(err.observedDepth).toBe(1024);
    expect(err.threshold).toBe(1000);
    expect(err.retryAfterSeconds).toBe(7);
  });

  it('formats a message string containing every field for operator log scraping', () => {
    const err = new BackpressureError(baseOpts);
    expect(err.message).toContain('orders-prod');
    expect(err.message).toContain('1024');
    expect(err.message).toContain('1000');
    expect(err.message).toContain('7');
    expect(err.message).toMatch(/backpressure/i);
  });

  it('preserves zero-valued numeric fields (does not coerce to default)', () => {
    // 0-depth backpressure is unusual but legal — e.g. an admin manually
    // setting threshold=0 to force a circuit-open state. The class must
    // store the zero literally, not silently substitute a default.
    const err = new BackpressureError({
      queueName: 'q',
      observedDepth: 0,
      threshold: 0,
      retryAfterSeconds: 0,
    });
    expect(err.observedDepth).toBe(0);
    expect(err.threshold).toBe(0);
    expect(err.retryAfterSeconds).toBe(0);
  });

  it('preserves an empty queueName without throwing (defensive — callers should validate, but the class does not)', () => {
    // Pins current behavior: the class trusts its caller. If we later
    // add validation, this test should flip to `expect(() => ...).toThrow`.
    const err = new BackpressureError({ ...baseOpts, queueName: '' });
    expect(err.queueName).toBe('');
    expect(err.status).toBe(429);
  });
});

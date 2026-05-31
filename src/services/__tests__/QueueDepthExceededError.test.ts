import {
  QueueDepthExceededError,
  computeRetryAfter,
} from '../QueueDepthExceededError.js';

describe('computeRetryAfter', () => {
  describe('saturation segment (ratio >= 1.0)', () => {
    it('returns 30 when current depth equals max depth', () => {
      expect(computeRetryAfter(100, 100)).toBe(30);
    });

    it('returns 30 when current depth exceeds max depth', () => {
      expect(computeRetryAfter(150, 100)).toBe(30);
    });
  });

  describe('high-pressure segment (0.9 <= ratio < 1.0)', () => {
    it('returns 15 at the 0.9 boundary', () => {
      expect(computeRetryAfter(90, 100)).toBe(15);
    });

    it('returns 22 at ratio 0.95 (linear interpolation midpoint)', () => {
      // Algebraic midpoint between 15 (at 0.9) and 30 (at 1.0) is 22.5.
      // IEEE-754 makes (0.95 - 0.9) compute to ~0.04999999..., so the actual
      // pre-round value is ~22.4999... → Math.round → 22, not 23.
      // Pins the floating-point reality.
      expect(computeRetryAfter(95, 100)).toBe(22);
    });

    it('returns 28 just below saturation (ratio 0.99)', () => {
      // Algebraically 28.5 → would round to 29; but (0.99 - 0.9) ≈ 0.0899999...
      // so the pre-round value is ~28.4999... → Math.round → 28.
      expect(computeRetryAfter(99, 100)).toBe(28);
    });
  });

  describe('moderate-pressure segment (0.8 <= ratio < 0.9)', () => {
    it('returns 8 at the 0.8 boundary', () => {
      expect(computeRetryAfter(80, 100)).toBe(8);
    });

    it('returns 11 at ratio 0.85 (linear interpolation midpoint)', () => {
      // Algebraically 8 + 3.5 = 11.5 → would round to 12; but
      // (0.85 - 0.8) ≈ 0.04999999... so the pre-round value is
      // ~11.4999... → Math.round → 11. Pins the floating-point reality.
      expect(computeRetryAfter(85, 100)).toBe(11);
    });

    it('returns 14 just below the 0.9 boundary (ratio 0.89)', () => {
      // 8 + (0.89 - 0.8) / 0.1 * 7 = 8 + 6.3 = 14.3 → rounds to 14
      expect(computeRetryAfter(89, 100)).toBe(14);
    });
  });

  describe('floor segment (ratio < 0.8)', () => {
    it('returns 5 at ratio 0.79', () => {
      expect(computeRetryAfter(79, 100)).toBe(5);
    });

    it('returns 5 at ratio 0', () => {
      expect(computeRetryAfter(0, 100)).toBe(5);
    });

    it('returns 5 even when current depth is negative (no special handling)', () => {
      // Negative depth is nonsensical at runtime but the helper does not panic;
      // it just falls through to the floor segment.
      expect(computeRetryAfter(-50, 100)).toBe(5);
    });
  });

  describe('degenerate max-depth values', () => {
    it('returns 5 when max depth is zero (division-by-zero guard)', () => {
      expect(computeRetryAfter(10, 0)).toBe(5);
    });

    it('returns 5 when max depth is negative', () => {
      // Documents the existing guard: maxDepth <= 0 short-circuits to 5,
      // regardless of currentDepth.
      expect(computeRetryAfter(10, -1)).toBe(5);
    });

    it('returns 5 for the zero/zero edge case', () => {
      expect(computeRetryAfter(0, 0)).toBe(5);
    });
  });

  describe('Infinity / non-finite inputs', () => {
    it('saturates at 30 when current depth is Infinity', () => {
      expect(computeRetryAfter(Infinity, 100)).toBe(30);
    });

    it('returns 5 when max depth is Infinity (ratio collapses to 0)', () => {
      expect(computeRetryAfter(100, Infinity)).toBe(5);
    });
  });
});

describe('QueueDepthExceededError', () => {
  it('captures all four required fields on construction', () => {
    const err = new QueueDepthExceededError({
      queueId: 'orders',
      currentDepth: 105,
      maxDepth: 100,
      retryAfter: 30,
    });
    expect(err.queueId).toBe('orders');
    expect(err.currentDepth).toBe(105);
    expect(err.maxDepth).toBe(100);
    expect(err.retryAfter).toBe(30);
  });

  it('pins HTTP status to 429', () => {
    const err = new QueueDepthExceededError({
      queueId: 'q',
      currentDepth: 10,
      maxDepth: 5,
    });
    expect(err.status).toBe(429);
  });

  it('defaults retryAfter to 5 when not supplied', () => {
    const err = new QueueDepthExceededError({
      queueId: 'q',
      currentDepth: 10,
      maxDepth: 5,
    });
    expect(err.retryAfter).toBe(5);
  });

  it('sets name to "QueueDepthExceededError"', () => {
    const err = new QueueDepthExceededError({
      queueId: 'q',
      currentDepth: 10,
      maxDepth: 5,
    });
    expect(err.name).toBe('QueueDepthExceededError');
  });

  it('formats the message to include queue id and depth/max', () => {
    const err = new QueueDepthExceededError({
      queueId: 'orders',
      currentDepth: 105,
      maxDepth: 100,
    });
    expect(err.message).toContain('QUEUE_DEPTH_EXCEEDED');
    expect(err.message).toContain('orders');
    expect(err.message).toContain('105');
    expect(err.message).toContain('max_depth=100');
  });

  it('is an instance of Error (catchable by generic handlers)', () => {
    const err = new QueueDepthExceededError({
      queueId: 'q',
      currentDepth: 10,
      maxDepth: 5,
    });
    expect(err).toBeInstanceOf(Error);
  });

  describe('errorPayload', () => {
    it('returns the structured P5-Phase-1 contract body', () => {
      const err = new QueueDepthExceededError({
        queueId: 'orders',
        currentDepth: 105,
        maxDepth: 100,
        retryAfter: 30,
      });
      expect(err.errorPayload).toEqual({
        error: 'QUEUE_DEPTH_EXCEEDED',
        queueId: 'orders',
        currentDepth: 105,
        maxDepth: 100,
        retryAfter: 30,
      });
    });

    it('uses the defaulted retryAfter when constructor omitted it', () => {
      const err = new QueueDepthExceededError({
        queueId: 'q',
        currentDepth: 10,
        maxDepth: 5,
      });
      expect(err.errorPayload.retryAfter).toBe(5);
    });

    it('returns a fresh object each access (no shared mutable reference)', () => {
      // The payload is derived via a getter — mutating one copy must not
      // affect another. Pins the getter-not-cached-property semantics.
      const err = new QueueDepthExceededError({
        queueId: 'q',
        currentDepth: 10,
        maxDepth: 5,
      });
      const a = err.errorPayload;
      const b = err.errorPayload;
      expect(a).not.toBe(b);
      expect(a).toEqual(b);
    });
  });
});

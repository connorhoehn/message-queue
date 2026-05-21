// Unit tests for computeRetryAfter (P5 Phase 2 — proportional retryAfter).
//
// The function maps queue fullness ratio to Retry-After seconds:
//   100% full  → 30s
//    90% full  → 15s
//    80% full  → 8s
//   <80% full  → 5s (floor)
// With linear interpolation between each anchor pair.

import { computeRetryAfter } from '../../src/services/QueueDepthExceededError.js';

describe('computeRetryAfter', () => {
  it('100% full → 30s', () => {
    expect(computeRetryAfter(10, 10)).toBe(30);
    expect(computeRetryAfter(100, 100)).toBe(30);
    // Over-full edge (can happen transiently)
    expect(computeRetryAfter(11, 10)).toBe(30);
  });

  it('90% full → 15s', () => {
    expect(computeRetryAfter(9, 10)).toBe(15);
    expect(computeRetryAfter(90, 100)).toBe(15);
  });

  it('80% full → 8s', () => {
    expect(computeRetryAfter(8, 10)).toBe(8);
    expect(computeRetryAfter(80, 100)).toBe(8);
  });

  it('<80% full → 5s (floor)', () => {
    expect(computeRetryAfter(5, 10)).toBe(5);
    expect(computeRetryAfter(0, 10)).toBe(5);
    expect(computeRetryAfter(79, 100)).toBe(5);
  });

  it('midpoint 95% → between 15 and 30', () => {
    const v = computeRetryAfter(95, 100);
    expect(v).toBeGreaterThanOrEqual(15);
    expect(v).toBeLessThanOrEqual(30);
  });

  it('midpoint 85% → between 8 and 15', () => {
    const v = computeRetryAfter(85, 100);
    expect(v).toBeGreaterThanOrEqual(8);
    expect(v).toBeLessThanOrEqual(15);
  });

  it('maxDepth=0 → 5s (guard against divide-by-zero)', () => {
    expect(computeRetryAfter(0, 0)).toBe(5);
    expect(computeRetryAfter(5, 0)).toBe(5);
  });

  it('values increase monotonically as ratio increases across anchors', () => {
    const at80 = computeRetryAfter(80, 100);
    const at90 = computeRetryAfter(90, 100);
    const at100 = computeRetryAfter(100, 100);
    expect(at80).toBeLessThanOrEqual(at90);
    expect(at90).toBeLessThanOrEqual(at100);
  });
});

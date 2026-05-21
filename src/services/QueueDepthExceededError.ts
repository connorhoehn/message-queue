// P5 Phase 1 — hard queue-depth quota error.
//
// Thrown by QueueService.sendMessage / sendMessageBatch when a queue's
// total message count (pending + in-flight) meets or exceeds its
// configured `max_depth`. Routes translate this into HTTP 429 with a
// structured body so producers can distinguish a quota hard-stop from a
// transient backpressure signal (BackpressureError).
//
// P5 Phase 2: retryAfter is now proportional to queue fullness.
// Anchors: 100% full → 30s, 90% → 15s, 80% → 8s, linear between them,
// minimum 5s below 80%.

/**
 * Compute a proportional Retry-After value (seconds) based on how full
 * the queue is. Three linear segments:
 *
 *   ratio >= 1.0  → 30s
 *   0.9 <= ratio < 1.0 → 15s..30s (linear)
 *   0.8 <= ratio < 0.9 → 8s..15s  (linear)
 *   ratio < 0.8        → 5s       (floor)
 *
 * Pure function — safe to test in isolation.
 */
export function computeRetryAfter(currentDepth: number, maxDepth: number): number {
  if (maxDepth <= 0) return 5;
  const ratio = currentDepth / maxDepth;
  if (ratio >= 1.0) return 30;
  if (ratio >= 0.9) {
    // Linear interpolation: 0.9→15, 1.0→30
    return Math.round(15 + (ratio - 0.9) / 0.1 * 15);
  }
  if (ratio >= 0.8) {
    // Linear interpolation: 0.8→8, 0.9→15
    return Math.round(8 + (ratio - 0.8) / 0.1 * 7);
  }
  return 5;
}

export class QueueDepthExceededError extends Error {
  /** HTTP status to return when this error reaches the route layer. */
  readonly status = 429;
  /** Source queue name, for logging and response body. */
  readonly queueId: string;
  /** Observed total depth (pending + in-flight) at the time of rejection. */
  readonly currentDepth: number;
  /** Configured hard cap that was reached. */
  readonly maxDepth: number;
  /** Suggested retry delay in seconds for the `Retry-After` header. */
  readonly retryAfter: number;

  constructor(opts: {
    queueId: string;
    currentDepth: number;
    maxDepth: number;
    retryAfter?: number;
  }) {
    super(
      `QUEUE_DEPTH_EXCEEDED: queue "${opts.queueId}" has ${opts.currentDepth} messages ` +
        `(max_depth=${opts.maxDepth})`,
    );
    this.name = 'QueueDepthExceededError';
    this.queueId = opts.queueId;
    this.currentDepth = opts.currentDepth;
    this.maxDepth = opts.maxDepth;
    this.retryAfter = opts.retryAfter ?? 5;
  }

  /** Structured response body per the P5 Phase 1 contract. */
  get errorPayload(): {
    error: 'QUEUE_DEPTH_EXCEEDED';
    queueId: string;
    currentDepth: number;
    maxDepth: number;
    retryAfter: number;
  } {
    return {
      error: 'QUEUE_DEPTH_EXCEEDED',
      queueId: this.queueId,
      currentDepth: this.currentDepth,
      maxDepth: this.maxDepth,
      retryAfter: this.retryAfter,
    };
  }
}

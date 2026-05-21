// P5 Phase 1 — hard queue-depth quota error.
//
// Thrown by QueueService.sendMessage / sendMessageBatch when a queue's
// total message count (pending + in-flight) meets or exceeds its
// configured `max_depth`. Routes translate this into HTTP 429 with a
// structured body so producers can distinguish a quota hard-stop from a
// transient backpressure signal (BackpressureError).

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

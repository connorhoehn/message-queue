// P5.3 — backpressure signal for producers.
//
// Thrown by QueueService.sendMessage / sendMessageBatch when a queue's
// approximate depth exceeds its configured `backpressure_threshold`.
// Routes translate this into HTTP 429 with a `Retry-After: <seconds>`
// header so well-behaved producers (event-catalog's DurableTransport,
// platform-api's outbox-drainer) can back off with jittered retry
// instead of silently DLQ'ing under load.
//
// Cross-repo contract is documented in
// `.agent/EVENT-CATALOG-HANDOFFS-2026-05-18.md` (Handoff 3).

export class BackpressureError extends Error {
  /** HTTP status to return when this error reaches the route layer. */
  readonly status = 429;
  /** Seconds the producer should wait before retrying. */
  readonly retryAfterSeconds: number;
  /** Source queue name, for metric labeling + logging context. */
  readonly queueName: string;
  /** Observed approximate depth at the time of rejection. */
  readonly observedDepth: number;
  /** Configured threshold that was exceeded. */
  readonly threshold: number;

  constructor(opts: {
    queueName: string;
    observedDepth: number;
    threshold: number;
    retryAfterSeconds: number;
  }) {
    super(
      `Backpressure: queue ${opts.queueName} depth ${opts.observedDepth} ` +
        `>= threshold ${opts.threshold}. Retry after ${opts.retryAfterSeconds}s.`,
    );
    this.name = 'BackpressureError';
    this.queueName = opts.queueName;
    this.observedDepth = opts.observedDepth;
    this.threshold = opts.threshold;
    this.retryAfterSeconds = opts.retryAfterSeconds;
  }
}

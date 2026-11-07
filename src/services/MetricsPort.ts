// MetricsPort — services-owned contract for the small subset of metric
// counters the service layer needs to bump. The api/metrics.ts collector
// implements this port; services never import from api/ to avoid a
// services → api layering inversion.
//
// Scope (hub#1254): QueueService.ts + QueueAuditLog.ts. Follow-up
// batches will widen the port (or split it) as the other 4 services
// adopt injection. Keep the interface minimal — add a method only when
// a concrete call site needs it, not speculatively.

export interface MetricsPort {
  /** P5.4 — bump audit write success counter for (action, resource). */
  incrementAuditEntries(action: string, resource: string, count?: number): void;
  /** P5.4 — bump audit write failure counter for (action, reason). */
  incrementAuditFailures(action: string, reason: string, count?: number): void;
  /** P5.x — bump DLQ redrive counter for (queue, outcome). */
  incrementRedriveTotal(queue: string, outcome: 'success' | 'error', count?: number): void;
  /** P5.3 — bump backpressure counter for a queue. */
  incrementBackpressureEmitted(queue: string, count?: number): void;
  /**
   * Bump consumer-group rebalance counter. `group` is optional; when
   * supplied the per-group breakdown is also bumped.
   */
  incrementConsumerGroupRebalance(group?: string): void;
  /** Set live active-member count for a consumer group (gauge). */
  setConsumerGroupActiveMembers(group: string, count: number): void;
  /** Set current committed offset for a (group, queue) pair (gauge). */
  setConsumerGroupCommittedOffset(group: string, queue: string, offset: number): void;
  /** Set live count of open admin WebSocket connections (gauge). */
  setWsConnectionsActive(count: number): void;
  /** Set total live count of queue subscriptions across all clients (gauge). */
  setWsSubscriptionsActive(count: number): void;
  /** Set live subscriber count for one queue (gauge keyed by queue name). */
  setWsSubscribersForQueue(queue: string, count: number): void;
  /** Bump count of acknowledged WS pushes. */
  incrementWsAcks(count?: number): void;
  /** Bump count of WS pushes delivered to subscribers. */
  incrementWsMessagesPushed(count?: number): void;
  /** Bump count of delayed messages promoted into the active queue. */
  incrementDelayedMessagesPromoted(count?: number): void;
  /** Bump count of delayed-sweeper promotion errors. */
  incrementDelayedSweeperErrors(count?: number): void;
  /** Bump DLQ-routing counter for (queue, reason). */
  incrementDlqRouted(queue: string, reason: string, count?: number): void;
  /**
   * Observe one wall-clock receive→delete duration sample (ms) for the
   * `mq_message_processing_duration_ms` histogram. Negative / non-finite
   * samples should be dropped silently by the implementation.
   */
  observeMessageProcessingDuration(durationMs: number): void;
  /**
   * Generic counter escape hatch. Use the discrete methods above when one
   * exists. Today `mq_messages_compressed_total` and `schema_lookup_failed_total` flow through here.
   */
  incrementCounter(name: string, value: number): void;
  /**
   * Generic gauge escape hatch. Use the discrete setters above when one
   * exists. Today only `mq_compression_ratio` flows through here.
   */
  setGauge(name: string, value: number): void;
}

/**
 * Default no-op implementation. Used when a service is constructed
 * without an explicit `metrics` option AND `setDefaultMetricsPort` has
 * not been called. Useful in tests that don't care about metric
 * accounting and want a quiet default.
 */
export class NoopMetricsPort implements MetricsPort {
  incrementAuditEntries(): void {}
  incrementAuditFailures(): void {}
  incrementRedriveTotal(): void {}
  incrementBackpressureEmitted(): void {}
  incrementConsumerGroupRebalance(): void {}
  setConsumerGroupActiveMembers(): void {}
  setConsumerGroupCommittedOffset(): void {}
  setWsConnectionsActive(): void {}
  setWsSubscriptionsActive(): void {}
  setWsSubscribersForQueue(): void {}
  incrementWsAcks(): void {}
  incrementWsMessagesPushed(): void {}
  incrementDelayedMessagesPromoted(): void {}
  incrementDelayedSweeperErrors(): void {}
  incrementDlqRouted(): void {}
  observeMessageProcessingDuration(): void {}
  incrementCounter(): void {}
  setGauge(): void {}
}

let defaultPort: MetricsPort = new NoopMetricsPort();

/**
 * Set the process-wide default metrics port. Called once at application
 * boot from `server/index.ts`, where the api-layer `metricsCollector`
 * gets wired in. Services constructed without an explicit `metrics`
 * option fall back to whatever port is set here.
 */
export function setDefaultMetricsPort(port: MetricsPort): void {
  defaultPort = port;
}

/** Read the current default port. Services use this as their fallback. */
export function getDefaultMetricsPort(): MetricsPort {
  return defaultPort;
}

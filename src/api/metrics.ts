// Prometheus metrics

interface HistogramBucket {
  le: number; // less-than-or-equal-to upper bound
  count: number;
}

interface Histogram {
  buckets: HistogramBucket[];
  sum: number;
  count: number;
}

export interface Metrics {
  messagesSent: number;
  messagesReceived: number;
  messagesDeleted: number;
  messagesInFlight: number;
  messagesSentToDlq: number;
  queuesCreated: number;
  queuesDeleted: number;
  consumerGroupRebalances: number;
  apiRequests: Map<string, number>;
  apiErrors: Map<string, number>;
  apiRequestDuration: Map<string, Histogram>; // endpoint+method -> histogram
  wsConnectionsActive: number;
  wsSubscriptionsActive: number;
  wsMessagesPushed: number;
  wsAcksTotal: number;
  failoversTotal: number;
  shardReassignmentsTotal: number;
  replicationLagSeconds: number;
  replicationPendingMutations: number;
}

export class MetricsCollector {
  private readonly histogramBuckets = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10];

  private metrics: Metrics = {
    messagesSent: 0,
    messagesReceived: 0,
    messagesDeleted: 0,
    messagesInFlight: 0,
    messagesSentToDlq: 0,
    queuesCreated: 0,
    queuesDeleted: 0,
    consumerGroupRebalances: 0,
    apiRequests: new Map(),
    apiErrors: new Map(),
    apiRequestDuration: new Map(),
    wsConnectionsActive: 0,
    wsSubscriptionsActive: 0,
    wsMessagesPushed: 0,
    wsAcksTotal: 0,
    failoversTotal: 0,
    shardReassignmentsTotal: 0,
    replicationLagSeconds: 0,
    replicationPendingMutations: 0,
  };

  private createHistogram(): Histogram {
    return {
      buckets: this.histogramBuckets.map((le) => ({ le, count: 0 })),
      sum: 0,
      count: 0,
    };
  }

  incrementMessagesSent(count = 1): void {
    this.metrics.messagesSent += count;
  }

  incrementMessagesReceived(count = 1): void {
    this.metrics.messagesReceived += count;
  }

  incrementMessagesDeleted(count = 1): void {
    this.metrics.messagesDeleted += count;
  }

  setMessagesInFlight(count: number): void {
    this.metrics.messagesInFlight = count;
  }

  incrementMessagesSentToDlq(count = 1): void {
    this.metrics.messagesSentToDlq += count;
  }

  incrementQueuesCreated(): void {
    this.metrics.queuesCreated++;
  }

  incrementQueuesDeleted(): void {
    this.metrics.queuesDeleted++;
  }

  incrementConsumerGroupRebalance(): void {
    this.metrics.consumerGroupRebalances++;
  }

  incrementApiRequest(endpoint: string): void {
    this.metrics.apiRequests.set(endpoint, (this.metrics.apiRequests.get(endpoint) ?? 0) + 1);
  }

  incrementApiError(endpoint: string): void {
    this.metrics.apiErrors.set(endpoint, (this.metrics.apiErrors.get(endpoint) ?? 0) + 1);
  }

  observeApiDuration(method: string, endpoint: string, durationSeconds: number): void {
    const key = `${method} ${endpoint}`;
    let histogram = this.metrics.apiRequestDuration.get(key);
    if (!histogram) {
      histogram = this.createHistogram();
      this.metrics.apiRequestDuration.set(key, histogram);
    }

    histogram.sum += durationSeconds;
    histogram.count += 1;

    // Increment bucket counts for all buckets where durationSeconds <= le
    for (const bucket of histogram.buckets) {
      if (durationSeconds <= bucket.le) {
        bucket.count += 1;
      }
    }
  }

  setWsConnectionsActive(count: number): void {
    this.metrics.wsConnectionsActive = count;
  }

  setWsSubscriptionsActive(count: number): void {
    this.metrics.wsSubscriptionsActive = count;
  }

  incrementWsMessagesPushed(count = 1): void {
    this.metrics.wsMessagesPushed += count;
  }

  incrementWsAcks(count = 1): void {
    this.metrics.wsAcksTotal += count;
  }

  incrementFailovers(count = 1): void {
    this.metrics.failoversTotal += count;
  }

  incrementShardReassignments(count = 1): void {
    this.metrics.shardReassignmentsTotal += count;
  }

  setReplicationLag(lagSeconds: number, pendingMutations: number): void {
    this.metrics.replicationLagSeconds = lagSeconds;
    this.metrics.replicationPendingMutations = pendingMutations;
  }

  getMetrics(): Metrics {
    return this.metrics;
  }

  toPrometheus(queueDepthSnapshot?: Map<string, { pending: number; inflight: number }>): string {
    const lines: string[] = [];

    lines.push('# HELP messages_sent_total Total number of messages sent');
    lines.push('# TYPE messages_sent_total counter');
    lines.push(`messages_sent_total ${this.metrics.messagesSent}`);
    lines.push('');

    lines.push('# HELP messages_received_total Total number of messages received');
    lines.push('# TYPE messages_received_total counter');
    lines.push(`messages_received_total ${this.metrics.messagesReceived}`);
    lines.push('');

    lines.push('# HELP messages_deleted_total Total number of messages deleted');
    lines.push('# TYPE messages_deleted_total counter');
    lines.push(`messages_deleted_total ${this.metrics.messagesDeleted}`);
    lines.push('');

    lines.push('# HELP messages_in_flight Current number of messages in flight');
    lines.push('# TYPE messages_in_flight gauge');
    lines.push(`messages_in_flight ${this.metrics.messagesInFlight}`);
    lines.push('');

    lines.push('# HELP messages_sent_to_dlq_total Total number of messages sent to dead-letter queues');
    lines.push('# TYPE messages_sent_to_dlq_total counter');
    lines.push(`messages_sent_to_dlq_total ${this.metrics.messagesSentToDlq}`);
    lines.push('');

    lines.push('# HELP queues_created_total Total number of queues created');
    lines.push('# TYPE queues_created_total counter');
    lines.push(`queues_created_total ${this.metrics.queuesCreated}`);
    lines.push('');

    lines.push('# HELP queues_deleted_total Total number of queues deleted');
    lines.push('# TYPE queues_deleted_total counter');
    lines.push(`queues_deleted_total ${this.metrics.queuesDeleted}`);
    lines.push('');

    lines.push('# HELP consumer_group_rebalances_total Total number of consumer group rebalances');
    lines.push('# TYPE consumer_group_rebalances_total counter');
    lines.push(`consumer_group_rebalances_total ${this.metrics.consumerGroupRebalances}`);
    lines.push('');

    lines.push('# HELP failovers_total Total number of cluster node failovers detected');
    lines.push('# TYPE failovers_total counter');
    lines.push(`failovers_total ${this.metrics.failoversTotal}`);
    lines.push('');

    lines.push('# HELP shard_reassignments_total Total number of queue shard reassignments');
    lines.push('# TYPE shard_reassignments_total counter');
    lines.push(`shard_reassignments_total ${this.metrics.shardReassignmentsTotal}`);
    lines.push('');

    lines.push('# HELP api_requests_total Total number of API requests by endpoint');
    lines.push('# TYPE api_requests_total counter');
    for (const [endpoint, count] of this.metrics.apiRequests.entries()) {
      lines.push(`api_requests_total{endpoint="${endpoint}"} ${count}`);
    }
    lines.push('');

    lines.push('# HELP api_errors_total Total number of API errors by endpoint');
    lines.push('# TYPE api_errors_total counter');
    for (const [endpoint, count] of this.metrics.apiErrors.entries()) {
      lines.push(`api_errors_total{endpoint="${endpoint}"} ${count}`);
    }
    lines.push('');

    lines.push('# HELP mq_api_request_duration_seconds API request latency histogram');
    lines.push('# TYPE mq_api_request_duration_seconds histogram');
    for (const [key, histogram] of this.metrics.apiRequestDuration.entries()) {
      const [method, ...endpointParts] = key.split(' ');
      const endpoint = endpointParts.join(' ');

      for (const bucket of histogram.buckets) {
        lines.push(
          `mq_api_request_duration_seconds_bucket{method="${method}",endpoint="${endpoint}",le="${bucket.le}"} ${bucket.count}`
        );
      }
      lines.push(
        `mq_api_request_duration_seconds_bucket{method="${method}",endpoint="${endpoint}",le="+Inf"} ${histogram.count}`
      );
      lines.push(
        `mq_api_request_duration_seconds_sum{method="${method}",endpoint="${endpoint}"} ${histogram.sum.toFixed(6)}`
      );
      lines.push(
        `mq_api_request_duration_seconds_count{method="${method}",endpoint="${endpoint}"} ${histogram.count}`
      );
    }
    lines.push('');

    lines.push('# HELP mq_ws_connections_active Current number of active WebSocket connections');
    lines.push('# TYPE mq_ws_connections_active gauge');
    lines.push(`mq_ws_connections_active ${this.metrics.wsConnectionsActive}`);
    lines.push('');

    lines.push('# HELP mq_ws_subscriptions_active Current number of active WebSocket queue subscriptions');
    lines.push('# TYPE mq_ws_subscriptions_active gauge');
    lines.push(`mq_ws_subscriptions_active ${this.metrics.wsSubscriptionsActive}`);
    lines.push('');

    lines.push('# HELP mq_ws_messages_pushed_total Total number of messages pushed to WebSocket clients');
    lines.push('# TYPE mq_ws_messages_pushed_total counter');
    lines.push(`mq_ws_messages_pushed_total ${this.metrics.wsMessagesPushed}`);
    lines.push('');

    lines.push('# HELP mq_ws_acks_total Total number of WebSocket message acknowledgments');
    lines.push('# TYPE mq_ws_acks_total counter');
    lines.push(`mq_ws_acks_total ${this.metrics.wsAcksTotal}`);
    lines.push('');

    lines.push('# HELP mq_replication_lag_seconds Replication lag to remote cluster in seconds');
    lines.push('# TYPE mq_replication_lag_seconds gauge');
    lines.push(`mq_replication_lag_seconds ${this.metrics.replicationLagSeconds.toFixed(3)}`);
    lines.push('');

    lines.push('# HELP mq_replication_pending_mutations Pending mutations awaiting replication');
    lines.push('# TYPE mq_replication_pending_mutations gauge');
    lines.push(`mq_replication_pending_mutations ${this.metrics.replicationPendingMutations}`);
    lines.push('');

    // Per-queue depth metrics (if snapshot provided)
    if (queueDepthSnapshot) {
      lines.push('# HELP mq_queue_depth Messages available for receive in queue');
      lines.push('# TYPE mq_queue_depth gauge');
      for (const [queueName, counts] of queueDepthSnapshot.entries()) {
        lines.push(`mq_queue_depth{queue="${queueName}"} ${counts.pending}`);
      }
      lines.push('');

      lines.push('# HELP mq_queue_inflight Messages currently in-flight (leased) in queue');
      lines.push('# TYPE mq_queue_inflight gauge');
      for (const [queueName, counts] of queueDepthSnapshot.entries()) {
        lines.push(`mq_queue_inflight{queue="${queueName}"} ${counts.inflight}`);
      }
      lines.push('');
    }

    return lines.join('\n');
  }
}

export const metricsCollector = new MetricsCollector();

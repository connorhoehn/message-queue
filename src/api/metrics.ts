// Prometheus metrics

export interface Metrics {
  messagesSent: number;
  messagesReceived: number;
  messagesDeleted: number;
  messagesInFlight: number;
  messagesSentToDlq: number;
  messagesExpired: number;
  queuesCreated: number;
  queuesDeleted: number;
  consumerGroupRebalances: number;
  delayedMessagesPromoted: number;
  delayedSweeperErrors: number;
  apiRequests: Map<string, number>;
  apiErrors: Map<string, number>;
}

export class MetricsCollector {
  private metrics: Metrics = {
    messagesSent: 0,
    messagesReceived: 0,
    messagesDeleted: 0,
    messagesInFlight: 0,
    messagesSentToDlq: 0,
    messagesExpired: 0,
    queuesCreated: 0,
    queuesDeleted: 0,
    consumerGroupRebalances: 0,
    delayedMessagesPromoted: 0,
    delayedSweeperErrors: 0,
    apiRequests: new Map(),
    apiErrors: new Map(),
  };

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

  incrementMessagesExpired(count = 1): void {
    this.metrics.messagesExpired += count;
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

  incrementDelayedMessagesPromoted(count = 1): void {
    this.metrics.delayedMessagesPromoted += count;
  }

  incrementDelayedSweeperErrors(count = 1): void {
    this.metrics.delayedSweeperErrors += count;
  }

  incrementApiRequest(endpoint: string): void {
    this.metrics.apiRequests.set(endpoint, (this.metrics.apiRequests.get(endpoint) ?? 0) + 1);
  }

  incrementApiError(endpoint: string): void {
    this.metrics.apiErrors.set(endpoint, (this.metrics.apiErrors.get(endpoint) ?? 0) + 1);
  }

  getMetrics(): Metrics {
    return this.metrics;
  }

  toPrometheus(): string {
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

    lines.push('# HELP messages_expired_total Total number of messages expired by retention sweeper');
    lines.push('# TYPE messages_expired_total counter');
    lines.push(`messages_expired_total ${this.metrics.messagesExpired}`);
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

    lines.push('# HELP delayed_messages_promoted_total Total number of delayed messages promoted to main queue');
    lines.push('# TYPE delayed_messages_promoted_total counter');
    lines.push(`delayed_messages_promoted_total ${this.metrics.delayedMessagesPromoted}`);
    lines.push('');

    lines.push('# HELP delayed_sweeper_errors_total Total number of delayed sweeper errors');
    lines.push('# TYPE delayed_sweeper_errors_total counter');
    lines.push(`delayed_sweeper_errors_total ${this.metrics.delayedSweeperErrors}`);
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

    return lines.join('\n');
  }
}

export const metricsCollector = new MetricsCollector();

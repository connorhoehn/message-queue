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
  clusterPeerCount: number;
  raftTerm: number;
  raftIsLeader: number; // 0 or 1
  replicationLagSeconds: number;
  clusterPartitionCount: number;
  // Labeled metrics (queue_name:reason -> count)
  messagesSentToDlqByQueue: Map<string, number>;
  dlqDepthByQueue: Map<string, number>;
  dlqRedriveByQueue: Map<string, number>;
  // Consumer group metrics (group_id -> count)
  consumerGroupMemberCount: Map<string, number>;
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
    clusterPeerCount: 0,
    raftTerm: 0,
    raftIsLeader: 0,
    replicationLagSeconds: 0,
    clusterPartitionCount: 0,
    messagesSentToDlqByQueue: new Map(),
    dlqDepthByQueue: new Map(),
    dlqRedriveByQueue: new Map(),
    consumerGroupMemberCount: new Map(),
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

  incrementCounter(_name: string, _labels?: Record<string, string>): void {
    // Generic counter for custom metrics (e.g., replication_mutations_received)
    // TODO: store in a separate map when more custom counters are needed
  }

  setClusterPeerCount(count: number): void {
    this.metrics.clusterPeerCount = count;
  }

  setRaftTerm(term: number): void {
    this.metrics.raftTerm = term;
  }

  setRaftIsLeader(isLeader: boolean): void {
    this.metrics.raftIsLeader = isLeader ? 1 : 0;
  }

  setReplicationLagSeconds(lag: number): void {
    this.metrics.replicationLagSeconds = lag;
  }

  setClusterPartitionCount(count: number): void {
    this.metrics.clusterPartitionCount = count;
  }

  incrementMessagesSentToDlqByQueue(queueName: string, reason: string, count = 1): void {
    const key = `${queueName}:${reason}`;
    this.metrics.messagesSentToDlqByQueue.set(
      key,
      (this.metrics.messagesSentToDlqByQueue.get(key) ?? 0) + count
    );
  }

  setDlqDepth(queueName: string, depth: number): void {
    this.metrics.dlqDepthByQueue.set(queueName, depth);
  }

  incrementDlqRedrive(queueName: string, count = 1): void {
    this.metrics.dlqRedriveByQueue.set(
      queueName,
      (this.metrics.dlqRedriveByQueue.get(queueName) ?? 0) + count
    );
  }

  setConsumerGroupMemberCount(groupId: string, count: number): void {
    this.metrics.consumerGroupMemberCount.set(groupId, count);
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

    lines.push('# HELP mq_cluster_peers Number of cluster peer nodes');
    lines.push('# TYPE mq_cluster_peers gauge');
    lines.push(`mq_cluster_peers ${this.metrics.clusterPeerCount}`);
    lines.push('');

    lines.push('# HELP mq_raft_term Current Raft term');
    lines.push('# TYPE mq_raft_term gauge');
    lines.push(`mq_raft_term ${this.metrics.raftTerm}`);
    lines.push('');

    lines.push('# HELP mq_raft_is_leader Whether this node is the Raft leader (1=leader, 0=follower)');
    lines.push('# TYPE mq_raft_is_leader gauge');
    lines.push(`mq_raft_is_leader ${this.metrics.raftIsLeader}`);
    lines.push('');

    lines.push('# HELP mq_replication_lag_seconds Replication lag in seconds');
    lines.push('# TYPE mq_replication_lag_seconds gauge');
    lines.push(`mq_replication_lag_seconds ${this.metrics.replicationLagSeconds}`);
    lines.push('');

    lines.push('# HELP mq_cluster_partition_count Number of queue partitions assigned to this node');
    lines.push('# TYPE mq_cluster_partition_count gauge');
    lines.push(`mq_cluster_partition_count ${this.metrics.clusterPartitionCount}`);
    lines.push('');

    lines.push('# HELP messages_sent_to_dlq_by_queue_total Messages sent to DLQ by queue and reason');
    lines.push('# TYPE messages_sent_to_dlq_by_queue_total counter');
    for (const [key, count] of this.metrics.messagesSentToDlqByQueue.entries()) {
      const [queueName, reason] = key.split(':');
      lines.push(`messages_sent_to_dlq_by_queue_total{queue="${queueName}",reason="${reason}"} ${count}`);
    }
    lines.push('');

    lines.push('# HELP dlq_depth_current Current number of messages in DLQ by queue');
    lines.push('# TYPE dlq_depth_current gauge');
    for (const [queueName, depth] of this.metrics.dlqDepthByQueue.entries()) {
      lines.push(`dlq_depth_current{queue="${queueName}"} ${depth}`);
    }
    lines.push('');

    lines.push('# HELP dlq_redrive_total Total number of messages redriven from DLQ by queue');
    lines.push('# TYPE dlq_redrive_total counter');
    for (const [queueName, count] of this.metrics.dlqRedriveByQueue.entries()) {
      lines.push(`dlq_redrive_total{queue="${queueName}"} ${count}`);
    }
    lines.push('');

    lines.push('# HELP consumer_group_members_current Current number of members in consumer group');
    lines.push('# TYPE consumer_group_members_current gauge');
    for (const [groupId, count] of this.metrics.consumerGroupMemberCount.entries()) {
      lines.push(`consumer_group_members_current{group="${groupId}"} ${count}`);
    }
    lines.push('');

    return lines.join('\n');
  }
}

export const metricsCollector = new MetricsCollector();

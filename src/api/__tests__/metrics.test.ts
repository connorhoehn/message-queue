// Unit tests for MetricsCollector

import { MetricsCollector } from '../metrics.js';

describe('MetricsCollector', () => {
  let collector: MetricsCollector;

  beforeEach(() => {
    collector = new MetricsCollector();
  });

  describe('counter increments', () => {
    test('should increment messagesSent', () => {
      collector.incrementMessagesSent();
      expect(collector.getMetrics().messagesSent).toBe(1);

      collector.incrementMessagesSent(5);
      expect(collector.getMetrics().messagesSent).toBe(6);
    });

    test('should increment messagesReceived', () => {
      collector.incrementMessagesReceived();
      expect(collector.getMetrics().messagesReceived).toBe(1);

      collector.incrementMessagesReceived(3);
      expect(collector.getMetrics().messagesReceived).toBe(4);
    });

    test('should increment messagesDeleted', () => {
      collector.incrementMessagesDeleted();
      expect(collector.getMetrics().messagesDeleted).toBe(1);

      collector.incrementMessagesDeleted(2);
      expect(collector.getMetrics().messagesDeleted).toBe(3);
    });

    test('should increment messagesSentToDlq', () => {
      collector.incrementMessagesSentToDlq();
      expect(collector.getMetrics().messagesSentToDlq).toBe(1);

      collector.incrementMessagesSentToDlq(4);
      expect(collector.getMetrics().messagesSentToDlq).toBe(5);
    });

    test('should increment queuesCreated', () => {
      collector.incrementQueuesCreated();
      expect(collector.getMetrics().queuesCreated).toBe(1);

      collector.incrementQueuesCreated();
      expect(collector.getMetrics().queuesCreated).toBe(2);
    });

    test('should increment queuesDeleted', () => {
      collector.incrementQueuesDeleted();
      expect(collector.getMetrics().queuesDeleted).toBe(1);
    });

    test('should increment consumerGroupRebalances', () => {
      collector.incrementConsumerGroupRebalance();
      expect(collector.getMetrics().consumerGroupRebalances).toBe(1);
    });
  });

  describe('gauge operations', () => {
    test('should set messagesInFlight', () => {
      collector.setMessagesInFlight(10);
      expect(collector.getMetrics().messagesInFlight).toBe(10);

      collector.setMessagesInFlight(5);
      expect(collector.getMetrics().messagesInFlight).toBe(5);
    });
  });

  describe('per-endpoint tracking', () => {
    test('should track API requests by endpoint', () => {
      collector.incrementApiRequest('/api/queues');
      collector.incrementApiRequest('/api/queues');
      collector.incrementApiRequest('/api/messages');

      const metrics = collector.getMetrics();
      expect(metrics.apiRequests.get('/api/queues')).toBe(2);
      expect(metrics.apiRequests.get('/api/messages')).toBe(1);
    });

    test('should track API errors by endpoint', () => {
      collector.incrementApiError('/api/queues');
      collector.incrementApiError('/api/queues');
      collector.incrementApiError('/api/messages');
      collector.incrementApiError('/api/messages');
      collector.incrementApiError('/api/messages');

      const metrics = collector.getMetrics();
      expect(metrics.apiErrors.get('/api/queues')).toBe(2);
      expect(metrics.apiErrors.get('/api/messages')).toBe(3);
    });

    test('should initialize endpoint count to 1 on first call', () => {
      collector.incrementApiRequest('/new-endpoint');
      expect(collector.getMetrics().apiRequests.get('/new-endpoint')).toBe(1);
    });
  });

  describe('toPrometheus', () => {
    test('should generate valid Prometheus format', () => {
      collector.incrementMessagesSent(10);
      collector.incrementMessagesReceived(5);
      collector.setMessagesInFlight(3);

      const output = collector.toPrometheus();

      expect(output).toContain('# HELP messages_sent_total Total number of messages sent');
      expect(output).toContain('# TYPE messages_sent_total counter');
      expect(output).toContain('messages_sent_total 10');

      expect(output).toContain('# HELP messages_received_total Total number of messages received');
      expect(output).toContain('# TYPE messages_received_total counter');
      expect(output).toContain('messages_received_total 5');

      expect(output).toContain('# HELP messages_in_flight Current number of messages in flight');
      expect(output).toContain('# TYPE messages_in_flight gauge');
      expect(output).toContain('messages_in_flight 3');
    });

    test('should include HELP and TYPE comments for all metrics', () => {
      const output = collector.toPrometheus();

      const expectedMetrics = [
        'messages_sent_total',
        'messages_received_total',
        'messages_deleted_total',
        'messages_in_flight',
        'messages_sent_to_dlq_total',
        'queues_created_total',
        'queues_deleted_total',
        'consumer_group_rebalances_total',
        'api_requests_total',
        'api_errors_total',
      ];

      for (const metric of expectedMetrics) {
        expect(output).toContain(`# HELP ${metric}`);
        expect(output).toContain(`# TYPE ${metric}`);
      }
    });

    test('should format endpoint metrics with labels', () => {
      collector.incrementApiRequest('/api/queues');
      collector.incrementApiRequest('/api/messages');
      collector.incrementApiError('/api/queues');

      const output = collector.toPrometheus();

      expect(output).toContain('api_requests_total{endpoint="/api/queues"} 1');
      expect(output).toContain('api_requests_total{endpoint="/api/messages"} 1');
      expect(output).toContain('api_errors_total{endpoint="/api/queues"} 1');
    });

    test('should show zero values for unincremented counters', () => {
      const output = collector.toPrometheus();

      expect(output).toContain('messages_sent_total 0');
      expect(output).toContain('messages_received_total 0');
      expect(output).toContain('queues_created_total 0');
    });

    test('should produce parseable Prometheus output', () => {
      collector.incrementMessagesSent(100);
      collector.incrementQueuesCreated();
      collector.incrementApiRequest('/test');

      const output = collector.toPrometheus();
      const lines = output.split('\n').filter((l) => l.trim() && !l.startsWith('#'));

      // Each non-comment line should be a valid metric
      for (const line of lines) {
        expect(line).toMatch(/^[a-z_]+(\{[^}]+\})?\s+[\d.]+$/);
      }
    });
  });

  describe('getMetrics', () => {
    test('should return current metrics snapshot', () => {
      collector.incrementMessagesSent(5);
      collector.incrementQueuesCreated();
      collector.setMessagesInFlight(2);

      const metrics = collector.getMetrics();

      expect(metrics.messagesSent).toBe(5);
      expect(metrics.queuesCreated).toBe(1);
      expect(metrics.messagesInFlight).toBe(2);
      expect(metrics.messagesReceived).toBe(0);
    });
  });
});

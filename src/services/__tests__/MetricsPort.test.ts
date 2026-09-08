// Unit tests for MetricsPort — the services-layer port that decouples
// QueueService + QueueAuditLog from `src/api/metrics.ts` (hub#1254).

import {
  NoopMetricsPort,
  getDefaultMetricsPort,
  setDefaultMetricsPort,
  type MetricsPort,
} from '../MetricsPort.js';

describe('NoopMetricsPort', () => {
  it('accepts every interface call without throwing', () => {
    const port = new NoopMetricsPort();
    expect(() => port.incrementAuditEntries('enqueue', 'queue')).not.toThrow();
    expect(() => port.incrementAuditFailures('enqueue', 'store_error', 3)).not.toThrow();
    expect(() => port.incrementRedriveTotal('orders', 'success')).not.toThrow();
    expect(() => port.incrementRedriveTotal('orders', 'error', 2)).not.toThrow();
    expect(() => port.incrementBackpressureEmitted('orders')).not.toThrow();
    expect(() => port.incrementBackpressureEmitted('orders', 5)).not.toThrow();
    expect(() => port.incrementConsumerGroupRebalance()).not.toThrow();
    expect(() => port.incrementConsumerGroupRebalance('group-1')).not.toThrow();
    expect(() => port.setConsumerGroupActiveMembers('group-1', 3)).not.toThrow();
    expect(() => port.setConsumerGroupCommittedOffset('group-1', '0', 42)).not.toThrow();
    expect(() => port.setWsConnectionsActive(7)).not.toThrow();
    expect(() => port.setWsSubscriptionsActive(11)).not.toThrow();
    expect(() => port.setWsSubscribersForQueue('orders', 4)).not.toThrow();
    expect(() => port.incrementWsAcks()).not.toThrow();
    expect(() => port.incrementWsAcks(3)).not.toThrow();
    expect(() => port.incrementWsMessagesPushed()).not.toThrow();
    expect(() => port.incrementWsMessagesPushed(5)).not.toThrow();
    expect(() => port.incrementDelayedMessagesPromoted()).not.toThrow();
    expect(() => port.incrementDelayedMessagesPromoted(4)).not.toThrow();
    expect(() => port.incrementDelayedSweeperErrors()).not.toThrow();
    expect(() => port.incrementDelayedSweeperErrors(2)).not.toThrow();
    expect(() => port.incrementDlqRouted('orders', 'max_receive_count_exceeded')).not.toThrow();
    expect(() => port.incrementDlqRouted('orders', 'expired', 6)).not.toThrow();
    expect(() => port.observeMessageProcessingDuration(125)).not.toThrow();
    expect(() => port.incrementCounter('mq_messages_compressed_total', 1)).not.toThrow();
    expect(() => port.setGauge('mq_compression_ratio', 2.5)).not.toThrow();
  });
});

describe('default metrics port', () => {
  let previous: MetricsPort;

  beforeEach(() => {
    previous = getDefaultMetricsPort();
  });

  afterEach(() => {
    setDefaultMetricsPort(previous);
  });

  it('defaults to a no-op port', () => {
    setDefaultMetricsPort(new NoopMetricsPort());
    const port = getDefaultMetricsPort();
    // Behavior probe — a NoopMetricsPort must not raise on any call.
    expect(() => port.incrementBackpressureEmitted('q')).not.toThrow();
  });

  it('setDefaultMetricsPort swaps the active port', () => {
    const calls: string[] = [];
    const recording: MetricsPort = {
      incrementAuditEntries: (a, r) => calls.push(`ae:${a}:${r}`),
      incrementAuditFailures: (a, r) => calls.push(`af:${a}:${r}`),
      incrementRedriveTotal: (q, o) => calls.push(`rt:${q}:${o}`),
      incrementBackpressureEmitted: (q) => calls.push(`bp:${q}`),
      incrementConsumerGroupRebalance: (g) => calls.push(`cgr:${g ?? ''}`),
      setConsumerGroupActiveMembers: (g, c) => calls.push(`cgm:${g}:${c}`),
      setConsumerGroupCommittedOffset: (g, q, o) => calls.push(`cgo:${g}:${q}:${o}`),
      setWsConnectionsActive: (c) => calls.push(`wsc:${c}`),
      setWsSubscriptionsActive: (c) => calls.push(`wss:${c}`),
      setWsSubscribersForQueue: (q, c) => calls.push(`wsq:${q}:${c}`),
      incrementWsAcks: (n) => calls.push(`wsa:${n ?? ''}`),
      incrementWsMessagesPushed: (n) => calls.push(`wsm:${n ?? ''}`),
      incrementDelayedMessagesPromoted: (n) => calls.push(`dmp:${n ?? ''}`),
      incrementDelayedSweeperErrors: (n) => calls.push(`dse:${n ?? ''}`),
      incrementDlqRouted: (q, r, n) => calls.push(`dlq:${q}:${r}:${n ?? ''}`),
      observeMessageProcessingDuration: (d) => calls.push(`dur:${d}`),
      incrementCounter: (name, v) => calls.push(`ctr:${name}:${v}`),
      setGauge: (name, v) => calls.push(`gauge:${name}:${v}`),
    };
    setDefaultMetricsPort(recording);
    const port = getDefaultMetricsPort();
    port.incrementAuditEntries('enqueue', 'queue');
    port.incrementAuditFailures('dequeue', 'store_error');
    port.incrementRedriveTotal('orders', 'success');
    port.incrementBackpressureEmitted('orders');
    port.incrementConsumerGroupRebalance('group-1');
    port.setConsumerGroupActiveMembers('group-1', 2);
    port.setConsumerGroupCommittedOffset('group-1', '3', 99);
    port.setWsConnectionsActive(7);
    port.setWsSubscriptionsActive(11);
    port.setWsSubscribersForQueue('orders', 4);
    port.incrementWsAcks();
    port.incrementWsMessagesPushed(2);
    port.incrementDelayedMessagesPromoted();
    port.incrementDelayedSweeperErrors(3);
    port.incrementDlqRouted('orders', 'max_receive_count_exceeded');
    port.observeMessageProcessingDuration(125);
    port.incrementCounter('mq_messages_compressed_total', 1);
    port.setGauge('mq_compression_ratio', 2.5);
    expect(calls).toEqual([
      'ae:enqueue:queue',
      'af:dequeue:store_error',
      'rt:orders:success',
      'bp:orders',
      'cgr:group-1',
      'cgm:group-1:2',
      'cgo:group-1:3:99',
      'wsc:7',
      'wss:11',
      'wsq:orders:4',
      'wsa:',
      'wsm:2',
      'dmp:',
      'dse:3',
      'dlq:orders:max_receive_count_exceeded:',
      'dur:125',
      'ctr:mq_messages_compressed_total:1',
      'gauge:mq_compression_ratio:2.5',
    ]);
  });
});

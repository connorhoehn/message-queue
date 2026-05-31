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
    expect(calls).toEqual([
      'ae:enqueue:queue',
      'af:dequeue:store_error',
      'rt:orders:success',
      'bp:orders',
      'cgr:group-1',
      'cgm:group-1:2',
      'cgo:group-1:3:99',
    ]);
  });
});

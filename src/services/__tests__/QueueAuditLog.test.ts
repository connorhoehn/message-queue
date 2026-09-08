// Unit tests for QueueAuditLog + InMemoryQueueAuditStore.
//
// QueueAuditLog is the per-queue audit trail (P5 Phase 2) used by
// QueueService.{enqueue,dequeue,delete,depth-exceeded}. Prior coverage
// reached it only indirectly via QueueService tests — this file
// exercises the surface directly: ring-buffer overflow, list pagination
// + `before` filter, fire-and-forget metrics on success vs. store
// failure, and the pk/sk/ttl record build.

import { jest } from '@jest/globals';
import {
  InMemoryQueueAuditStore,
  QueueAuditLog,
  type QueueAuditRecord,
  type QueueAuditStore,
} from '../QueueAuditLog.js';
import { metricsCollector } from '../../api/metrics.js';

const SEVEN_DAYS_SEC = 7 * 24 * 60 * 60;

function makeRecord(input: {
  queueId: string;
  operation: QueueAuditRecord['operation'];
  timestamp?: string;
  messageId?: string;
}): QueueAuditRecord {
  const ts = input.timestamp ?? new Date().toISOString();
  return {
    pk: `AUDIT#${input.queueId}`,
    sk: `${ts}#test`,
    queueId: input.queueId,
    operation: input.operation,
    messageId: input.messageId,
    timestamp: ts,
    ttl: Math.floor(Date.parse(ts) / 1000) + SEVEN_DAYS_SEC,
  };
}

describe('InMemoryQueueAuditStore', () => {
  let store: InMemoryQueueAuditStore;

  beforeEach(() => {
    store = new InMemoryQueueAuditStore();
  });

  it('appends rows partitioned per queueId and lists newest-first', async () => {
    await store.append(makeRecord({ queueId: 'q1', operation: 'enqueue', timestamp: '2026-01-01T00:00:00.000Z' }));
    await store.append(makeRecord({ queueId: 'q1', operation: 'dequeue', timestamp: '2026-01-01T00:00:01.000Z' }));
    await store.append(makeRecord({ queueId: 'q2', operation: 'enqueue', timestamp: '2026-01-01T00:00:02.000Z' }));

    const q1 = await store.list('q1');
    expect(q1).toHaveLength(2);
    expect(q1[0].operation).toBe('dequeue');
    expect(q1[1].operation).toBe('enqueue');

    const q2 = await store.list('q2');
    expect(q2).toHaveLength(1);
    expect(q2[0].operation).toBe('enqueue');
  });

  it('returns [] for an unknown queueId', async () => {
    expect(await store.list('does-not-exist')).toEqual([]);
  });

  it('rings to drop oldest entries when maxEntries is exceeded', async () => {
    const small = new InMemoryQueueAuditStore({ maxEntries: 3 });
    for (let i = 0; i < 5; i++) {
      await small.append(makeRecord({
        queueId: 'q',
        operation: 'enqueue',
        timestamp: `2026-01-01T00:00:0${i}.000Z`,
        messageId: `m${i}`,
      }));
    }
    const rows = await small.list('q', { limit: 10 });
    expect(rows).toHaveLength(3);
    expect(rows.map((r) => r.messageId)).toEqual(['m4', 'm3', 'm2']);
  });

  it('clamps list limit to [1, 1000] and defaults to 50', async () => {
    for (let i = 0; i < 75; i++) {
      await store.append(makeRecord({
        queueId: 'q',
        operation: 'enqueue',
        timestamp: `2026-01-01T00:01:${String(i).padStart(2, '0')}.000Z`,
      }));
    }
    expect(await store.list('q')).toHaveLength(50);
    expect(await store.list('q', { limit: 0 })).toHaveLength(1);
    expect(await store.list('q', { limit: -42 })).toHaveLength(1);
    expect(await store.list('q', { limit: 10_000 })).toHaveLength(75);
  });

  it('filters out entries with timestamp >= before (strictly less)', async () => {
    const tsA = '2026-01-01T00:00:00.000Z';
    const tsB = '2026-01-01T00:00:01.000Z';
    const tsC = '2026-01-01T00:00:02.000Z';
    await store.append(makeRecord({ queueId: 'q', operation: 'enqueue', timestamp: tsA, messageId: 'a' }));
    await store.append(makeRecord({ queueId: 'q', operation: 'enqueue', timestamp: tsB, messageId: 'b' }));
    await store.append(makeRecord({ queueId: 'q', operation: 'enqueue', timestamp: tsC, messageId: 'c' }));

    const beforeC = await store.list('q', { before: tsC });
    expect(beforeC.map((r) => r.messageId)).toEqual(['b', 'a']);

    const beforeA = await store.list('q', { before: tsA });
    expect(beforeA).toEqual([]);
  });

  it('clear empties every per-queue ring', async () => {
    await store.append(makeRecord({ queueId: 'q1', operation: 'enqueue' }));
    await store.append(makeRecord({ queueId: 'q2', operation: 'enqueue' }));
    await store.clear();
    expect(await store.list('q1')).toEqual([]);
    expect(await store.list('q2')).toEqual([]);
  });
});

describe('QueueAuditLog', () => {
  function makeRecordingStore() {
    const records: QueueAuditRecord[] = [];
    const store: QueueAuditStore = {
      async append(r) { records.push(r); },
      async list(queueId) { return records.filter((r) => r.queueId === queueId); },
      async clear() { records.length = 0; },
    };
    return { store, records };
  }

  // The fire-and-forget chain inside append() has two microtasks
  // (the store promise + the .then/.catch). One setImmediate yield
  // covers the full chain regardless of store implementation.
  async function drainFireAndForget(): Promise<void> {
    await new Promise<void>((resolve) => setImmediate(resolve));
  }

  it('builds pk/sk/ttl from the input timestamp and delegates to the store', async () => {
    const { store, records } = makeRecordingStore();
    const log = new QueueAuditLog({ store });
    const ts = '2026-05-30T12:00:00.000Z';

    log.append({ queueId: 'orders', operation: 'enqueue', messageId: 'msg-1', timestamp: ts });
    await drainFireAndForget();

    expect(records).toHaveLength(1);
    const r = records[0];
    expect(r.pk).toBe('AUDIT#orders');
    expect(r.sk.startsWith(`${ts}#`)).toBe(true);
    expect(r.sk.split('#')[1]).toHaveLength(8);
    expect(r.queueId).toBe('orders');
    expect(r.operation).toBe('enqueue');
    expect(r.messageId).toBe('msg-1');
    expect(r.timestamp).toBe(ts);
    expect(r.ttl).toBe(Math.floor(Date.parse(ts) / 1000) + SEVEN_DAYS_SEC);
  });

  it('defaults the timestamp to now when the caller omits it', async () => {
    const { store, records } = makeRecordingStore();
    const log = new QueueAuditLog({ store });
    const before = Date.now();
    log.append({ queueId: 'q', operation: 'enqueue' } as Parameters<QueueAuditLog['append']>[0]);
    await drainFireAndForget();
    const after = Date.now();

    const tsMs = Date.parse(records[0].timestamp);
    expect(tsMs).toBeGreaterThanOrEqual(before);
    expect(tsMs).toBeLessThanOrEqual(after);
  });

  it('assigns monotonically increasing counters across appends sharing a timestamp', async () => {
    const { store, records } = makeRecordingStore();
    const log = new QueueAuditLog({ store });
    const ts = '2026-05-30T12:00:00.000Z';
    for (let i = 0; i < 3; i++) {
      log.append({ queueId: 'q', operation: 'enqueue', timestamp: ts });
    }
    await drainFireAndForget();
    const counters = records.map((r) => Number(r.sk.split('#')[1]));
    expect(counters[1]).toBe(counters[0] + 1);
    expect(counters[2]).toBe(counters[1] + 1);
  });

  it('increments auditEntries on successful append', async () => {
    const { store } = makeRecordingStore();
    // hub#1254: pass the api-layer metricsCollector explicitly as the
    // MetricsPort so the assertion below reads the same counter the log
    // bumps.
    const log = new QueueAuditLog({ store, metrics: metricsCollector });
    const key = 'enqueue queue';
    const before = metricsCollector.getMetrics().auditEntries.get(key) ?? 0;

    log.append({ queueId: 'q', operation: 'enqueue', timestamp: '2026-05-30T12:00:00.000Z' });
    await drainFireAndForget();

    const after = metricsCollector.getMetrics().auditEntries.get(key) ?? 0;
    expect(after).toBe(before + 1);
  });

  it('increments auditFailures without throwing when the store rejects', async () => {
    const failing: QueueAuditStore = {
      async append() { throw new Error('boom'); },
      async list() { return []; },
      async clear() {},
    };
    const log = new QueueAuditLog({ store: failing, metrics: metricsCollector });
    const key = 'dequeue store_error';
    const before = metricsCollector.getMetrics().auditFailures.get(key) ?? 0;

    expect(() => log.append({
      queueId: 'q',
      operation: 'dequeue',
      timestamp: '2026-05-30T12:00:00.000Z',
    })).not.toThrow();

    await drainFireAndForget();

    const after = metricsCollector.getMetrics().auditFailures.get(key) ?? 0;
    expect(after).toBe(before + 1);
  });

  it('list and clear delegate to the underlying store', async () => {
    const { store } = makeRecordingStore();
    const listSpy = jest.spyOn(store, 'list');
    const clearSpy = jest.spyOn(store, 'clear');
    const log = new QueueAuditLog({ store });
    const opts = { limit: 25, before: '2026-05-30T12:00:00.000Z' };

    await log.list('orders', opts);
    await log.clear();

    expect(listSpy).toHaveBeenCalledWith('orders', opts);
    expect(clearSpy).toHaveBeenCalledTimes(1);
  });

  it('defaults to an in-memory store when no store is provided', async () => {
    const log = new QueueAuditLog();
    log.append({ queueId: 'default-q', operation: 'enqueue', timestamp: '2026-05-30T12:00:00.000Z' });
    await drainFireAndForget();
    const rows = await log.list('default-q');
    expect(rows).toHaveLength(1);
    expect(rows[0].operation).toBe('enqueue');
    await log.clear();
    expect(await log.list('default-q')).toEqual([]);
  });
});

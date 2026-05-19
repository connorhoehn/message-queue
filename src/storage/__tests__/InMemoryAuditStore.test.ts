// Unit tests for InMemoryAuditStore and the AuditLog wrapper.

import { InMemoryAuditStore } from '../InMemoryAuditStore.js';
import { AuditLog } from '../../services/AuditLog.js';
import type { AuditEntry } from '../AuditStore.js';

function makeEntry(over: Partial<AuditEntry> = {}): AuditEntry {
  return {
    timestamp: new Date().toISOString(),
    client_id: 'tester',
    operation: 'queue:create',
    target_resource: 'queue=foo',
    ...over,
  };
}

describe('InMemoryAuditStore', () => {
  let store: InMemoryAuditStore;

  beforeEach(async () => {
    store = new InMemoryAuditStore();
    await store.init();
  });

  afterEach(async () => {
    await store.shutdown();
  });

  it('round-trips a put then list', async () => {
    const entry = makeEntry();
    await store.put(entry);
    const got = await store.list();
    expect(got).toHaveLength(1);
    expect(got[0]).toEqual(entry);
  });

  it('returns entries newest-first', async () => {
    await store.put(makeEntry({ operation: 'one', timestamp: '2026-01-01T00:00:00.000Z' }));
    await store.put(makeEntry({ operation: 'two', timestamp: '2026-01-02T00:00:00.000Z' }));
    await store.put(makeEntry({ operation: 'three', timestamp: '2026-01-03T00:00:00.000Z' }));
    const got = await store.list();
    expect(got.map((r) => r.operation)).toEqual(['three', 'two', 'one']);
  });

  it('respects limit + offset for paging', async () => {
    for (let i = 0; i < 5; i++) {
      await store.put(makeEntry({ operation: `op-${i}` }));
    }
    const first = await store.list({ limit: 2 });
    expect(first.map((r) => r.operation)).toEqual(['op-4', 'op-3']);
    const next = await store.list({ limit: 2, offset: 2 });
    expect(next.map((r) => r.operation)).toEqual(['op-2', 'op-1']);
  });

  it('caps unbounded growth at maxEntries', async () => {
    const tight = new InMemoryAuditStore({ maxEntries: 3 });
    await tight.init();
    for (let i = 0; i < 10; i++) {
      await tight.put(makeEntry({ operation: `op-${i}` }));
    }
    const got = await tight.list();
    expect(got).toHaveLength(3);
    expect(got.map((r) => r.operation)).toEqual(['op-9', 'op-8', 'op-7']);
  });

  it('clear empties the store', async () => {
    await store.put(makeEntry());
    await store.clear();
    expect(await store.count()).toBe(0);
  });
});

describe('AuditLog (wrapper)', () => {
  it('persists fire-and-forget log() through the store', async () => {
    const store = new InMemoryAuditStore();
    const log = new AuditLog({ store });
    log.log({
      client_id: 'admin',
      operation: 'quota:set',
      target_resource: 'client_id=A',
      new_value: { produceMsgsPerSec: 5 },
    });
    // log() is fire-and-forget; flush gives the microtask queue a tick.
    await log.flush();
    // One more tick to settle the inner promise chain.
    await new Promise((r) => setImmediate(r));
    const entries = await log.getEntries();
    expect(entries).toHaveLength(1);
    expect(entries[0].operation).toBe('quota:set');
    expect(entries[0].new_value).toEqual({ produceMsgsPerSec: 5 });
  });

  it('stamps a fresh timestamp on each log() call', async () => {
    const store = new InMemoryAuditStore();
    const log = new AuditLog({ store });
    log.log({ client_id: 'a', operation: 'op-1', target_resource: 't' });
    await log.flush();
    await new Promise((r) => setImmediate(r));
    const entries = await log.getEntries();
    expect(entries[0].timestamp).toMatch(/^\d{4}-\d{2}-\d{2}T/);
  });
});

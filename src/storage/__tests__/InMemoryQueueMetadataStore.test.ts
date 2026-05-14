// Unit tests for InMemoryQueueMetadataStore.
//
// Round-trip semantics + createdAtMs preservation across overwrites.

import { InMemoryQueueMetadataStore } from '../InMemoryQueueMetadataStore.js';
import type { QueueConfiguration } from '../../types/index.js';

const cfg = (queue_name: string, overrides: Partial<QueueConfiguration> = {}): QueueConfiguration => ({
  queue_name,
  visibility_timeout_seconds: 30,
  message_retention_period_seconds: 345600,
  max_message_size_bytes: 262144,
  receive_wait_time_seconds: 0,
  delay_seconds: 0,
  fifo_queue: false,
  content_based_deduplication: false,
  ...overrides,
});

describe('InMemoryQueueMetadataStore', () => {
  let store: InMemoryQueueMetadataStore;

  beforeEach(async () => {
    store = new InMemoryQueueMetadataStore();
    await store.init();
  });

  afterEach(async () => {
    await store.shutdown();
  });

  test('put + get round-trip', async () => {
    const config = cfg('alpha');
    await store.put(config);
    const rec = await store.get('alpha');
    expect(rec).not.toBeNull();
    expect(rec!.queueName).toBe('alpha');
    expect(rec!.config.visibility_timeout_seconds).toBe(30);
    expect(rec!.createdAtMs).toBeGreaterThan(0);
    expect(rec!.updatedAtMs).toBeGreaterThanOrEqual(rec!.createdAtMs);
  });

  test('get returns null for unknown queue', async () => {
    const rec = await store.get('missing');
    expect(rec).toBeNull();
  });

  test('listQueueNames + list', async () => {
    await store.put(cfg('alpha'));
    await store.put(cfg('beta'));
    await store.put(cfg('gamma'));
    const names = await store.listQueueNames();
    expect(names.sort()).toEqual(['alpha', 'beta', 'gamma']);
    const recs = await store.list();
    expect(recs).toHaveLength(3);
    expect(recs.every((r) => r.createdAtMs > 0)).toBe(true);
  });

  test('delete removes the row', async () => {
    await store.put(cfg('alpha'));
    expect(await store.get('alpha')).not.toBeNull();
    await store.delete('alpha');
    expect(await store.get('alpha')).toBeNull();
    expect(await store.listQueueNames()).toEqual([]);
  });

  test('delete is idempotent (no-op when missing)', async () => {
    await expect(store.delete('never-existed')).resolves.toBeUndefined();
  });

  test('overwrite preserves createdAtMs and bumps updatedAtMs', async () => {
    await store.put(cfg('alpha', { visibility_timeout_seconds: 30 }));
    const before = await store.get('alpha');
    // Force a measurable Δ
    await new Promise((r) => setTimeout(r, 5));
    await store.put(cfg('alpha', { visibility_timeout_seconds: 60 }));
    const after = await store.get('alpha');
    expect(after!.createdAtMs).toBe(before!.createdAtMs);
    expect(after!.updatedAtMs).toBeGreaterThan(before!.updatedAtMs);
    expect(after!.config.visibility_timeout_seconds).toBe(60);
  });

  test('config copy is isolated from caller mutations', async () => {
    const config = cfg('alpha');
    await store.put(config);
    // Mutate the caller's reference; the stored row should be unaffected.
    config.visibility_timeout_seconds = 9999;
    const rec = await store.get('alpha');
    expect(rec!.config.visibility_timeout_seconds).toBe(30);
  });
});

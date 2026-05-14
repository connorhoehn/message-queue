// Unit tests for InMemoryConsumerOffsetStore.

import { InMemoryConsumerOffsetStore } from '../InMemoryConsumerOffsetStore.js';

describe('InMemoryConsumerOffsetStore', () => {
  let store: InMemoryConsumerOffsetStore;

  beforeEach(async () => {
    store = new InMemoryConsumerOffsetStore();
    await store.init();
  });

  afterEach(async () => {
    await store.shutdown();
  });

  test('commit + fetch round-trip', async () => {
    await store.commit('group-a', '0', 100);
    const rec = await store.fetch('group-a', '0');
    expect(rec).not.toBeNull();
    expect(rec!.offset).toBe(100);
    expect(rec!.groupId).toBe('group-a');
    expect(rec!.partition).toBe('0');
    expect(rec!.committedAtMs).toBeGreaterThan(0);
  });

  test('fetch returns null for unknown partition', async () => {
    expect(await store.fetch('group-a', '0')).toBeNull();
  });

  test('overwriting offset wins last', async () => {
    await store.commit('group-a', '0', 100);
    await store.commit('group-a', '0', 200);
    await store.commit('group-a', '0', 250);
    const rec = await store.fetch('group-a', '0');
    expect(rec!.offset).toBe(250);
  });

  test('listPartitionsForGroup returns committed partitions', async () => {
    await store.commit('group-a', '0', 1);
    await store.commit('group-a', '1', 2);
    await store.commit('group-a', '2', 3);
    await store.commit('group-b', '0', 99);
    const a = await store.listPartitionsForGroup('group-a');
    expect(a.sort()).toEqual(['0', '1', '2']);
    const b = await store.listPartitionsForGroup('group-b');
    expect(b).toEqual(['0']);
  });

  test('listPartitionsForGroup returns empty for unknown group', async () => {
    expect(await store.listPartitionsForGroup('never')).toEqual([]);
  });

  test('clearGroup removes all offsets for the group', async () => {
    await store.commit('group-a', '0', 1);
    await store.commit('group-a', '1', 2);
    await store.commit('group-b', '0', 99);
    await store.clearGroup('group-a');
    expect(await store.listPartitionsForGroup('group-a')).toEqual([]);
    expect(await store.fetch('group-a', '0')).toBeNull();
    // unrelated group untouched
    expect(await store.fetch('group-b', '0')).not.toBeNull();
  });

  test('clearGroup is idempotent', async () => {
    await expect(store.clearGroup('never-existed')).resolves.toBeUndefined();
  });
});

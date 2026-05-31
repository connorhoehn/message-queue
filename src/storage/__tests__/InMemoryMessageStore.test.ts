// Unit tests for InMemoryMessageStore — the no-op default implementation.
// Behavior contract: every method returns the documented "empty" answer
// without throwing, regardless of input. This locks the contract so a
// future change that accidentally introduces state can't slip in
// unnoticed.

import { InMemoryMessageStore } from '../InMemoryMessageStore.js';
import type { QueueConfiguration } from '../../types/index.js';
import type { Envelope } from 'distributed-core/messaging-queue';

function makeConfig(name = 'q-test'): QueueConfiguration {
  return {
    queue_name: name,
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 345600,
    max_message_size_bytes: 262144,
    max_inflight_messages: 120000,
    receive_wait_time_seconds: 0,
    delay_seconds: 0,
    fifo_queue: false,
    content_based_deduplication: false,
  };
}

function makeEnvelope(id = 'msg-1'): Envelope<{ body: string }> {
  return {
    id,
    body: { body: 'hello' },
    attemptCount: 0,
  } as unknown as Envelope<{ body: string }>;
}

describe('InMemoryMessageStore', () => {
  let store: InMemoryMessageStore;

  beforeEach(async () => {
    store = new InMemoryMessageStore();
    await store.init();
  });

  afterEach(async () => {
    await store.shutdown();
  });

  it('init + shutdown are no-ops and do not throw', async () => {
    const s = new InMemoryMessageStore();
    await expect(s.init()).resolves.toBeUndefined();
    await expect(s.shutdown()).resolves.toBeUndefined();
  });

  it('putQueueConfig accepts any config and returns void', async () => {
    await expect(store.putQueueConfig(makeConfig())).resolves.toBeUndefined();
  });

  it('getQueueConfig always returns null', async () => {
    await store.putQueueConfig(makeConfig('q-1'));
    await expect(store.getQueueConfig('q-1')).resolves.toBeNull();
    await expect(store.getQueueConfig('never-existed')).resolves.toBeNull();
  });

  it('listQueueNames always returns empty array', async () => {
    await store.putQueueConfig(makeConfig('q-1'));
    await store.putQueueConfig(makeConfig('q-2'));
    await expect(store.listQueueNames()).resolves.toEqual([]);
  });

  it('deleteQueue accepts any name and returns void', async () => {
    await expect(store.deleteQueue('q-test')).resolves.toBeUndefined();
    await expect(store.deleteQueue('never-existed')).resolves.toBeUndefined();
  });

  it('putMessage + putMessageBatch + deleteMessage accept any input and return void', async () => {
    await expect(store.putMessage('q', makeEnvelope())).resolves.toBeUndefined();
    await expect(
      store.putMessageBatch('q', [makeEnvelope('a'), makeEnvelope('b')]),
    ).resolves.toBeUndefined();
    await expect(store.putMessageBatch('q', [])).resolves.toBeUndefined();
    await expect(store.deleteMessage('q', 'msg-1')).resolves.toBeUndefined();
  });

  it('loadPending always returns empty array', async () => {
    await store.putMessage('q', makeEnvelope());
    await store.putMessageBatch('q', [makeEnvelope('a'), makeEnvelope('b')]);
    await expect(store.loadPending('q')).resolves.toEqual([]);
  });

  it('approximateMessageCount always returns 0', async () => {
    await store.putMessage('q', makeEnvelope());
    await store.putMessageBatch('q', [makeEnvelope('a'), makeEnvelope('b')]);
    await expect(store.approximateMessageCount('q')).resolves.toBe(0);
  });
});

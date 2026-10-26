// Unit tests for QueueStorageFactory — covers env-var resolution,
// in-memory vs Ddb branch selection, and the cache singleton behavior.
// Ddb branches are exercised via a stubbed DynamoDBClient (`clientOverride`)
// whose .send is jest-mocked, so DdbMessageStore.init()'s DescribeTable
// call never reaches AWS.

import { jest } from '@jest/globals';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  _resetMessageStoreCache,
  createConsumerOffsetStore,
  createDlqStore,
  createLeaseStore,
  createMessageStore,
  createQueueMetadataStore,
  resolveMessageStoreKind,
} from '../QueueStorageFactory.js';
import { InMemoryMessageStore } from '../InMemoryMessageStore.js';
import { InMemoryLeaseStore } from '../InMemoryLeaseStore.js';
import { InMemoryDlqStore } from '../InMemoryDlqStore.js';
import { InMemoryQueueMetadataStore } from '../InMemoryQueueMetadataStore.js';
import { InMemoryConsumerOffsetStore } from '../InMemoryConsumerOffsetStore.js';
import { DdbMessageStore } from '../DdbMessageStore.js';
import { DdbLeaseStore } from '../DdbLeaseStore.js';
import { DdbDlqStore } from '../DdbDlqStore.js';
import { DdbQueueMetadataStore } from '../DdbQueueMetadataStore.js';
import { DdbConsumerOffsetStore } from '../DdbConsumerOffsetStore.js';

function makeStubClient(): DynamoDBClient {
  const raw = new DynamoDBClient({ region: 'us-east-1' });
  jest.spyOn(raw, 'send').mockResolvedValue({} as never);
  return raw;
}

describe('QueueStorageFactory', () => {
  const originalEnv = process.env.MESSAGE_QUEUE_STORE;

  beforeEach(() => {
    _resetMessageStoreCache();
    delete process.env.MESSAGE_QUEUE_STORE;
  });

  afterEach(() => {
    _resetMessageStoreCache();
    if (originalEnv === undefined) {
      delete process.env.MESSAGE_QUEUE_STORE;
    } else {
      process.env.MESSAGE_QUEUE_STORE = originalEnv;
    }
  });

  describe('resolveMessageStoreKind', () => {
    it('uses the explicit override when provided', () => {
      expect(resolveMessageStoreKind('ddb')).toBe('ddb');
      expect(resolveMessageStoreKind('memory')).toBe('memory');
    });

    it('reads MESSAGE_QUEUE_STORE env var when no override', () => {
      process.env.MESSAGE_QUEUE_STORE = 'ddb';
      expect(resolveMessageStoreKind()).toBe('ddb');
      process.env.MESSAGE_QUEUE_STORE = 'dynamodb';
      expect(resolveMessageStoreKind()).toBe('ddb');
      process.env.MESSAGE_QUEUE_STORE = 'dynamo';
      expect(resolveMessageStoreKind()).toBe('ddb');
      process.env.MESSAGE_QUEUE_STORE = 'DDB';
      expect(resolveMessageStoreKind()).toBe('ddb');
    });

    it('defaults to memory only when env is unset, blank, or explicitly memory', () => {
      expect(resolveMessageStoreKind()).toBe('memory');
      process.env.MESSAGE_QUEUE_STORE = '';
      expect(resolveMessageStoreKind()).toBe('memory');
      process.env.MESSAGE_QUEUE_STORE = '  ';
      expect(resolveMessageStoreKind()).toBe('memory');
      process.env.MESSAGE_QUEUE_STORE = 'memory';
      expect(resolveMessageStoreKind()).toBe('memory');
    });

    it.each(['dydnamo', 'redis', 'false'])('rejects invalid storage mode %s', async (value) => {
      process.env.MESSAGE_QUEUE_STORE = value;
      expect(() => resolveMessageStoreKind()).toThrow('Invalid MESSAGE_QUEUE_STORE');
      await expect(createMessageStore()).rejects.toThrow('Invalid MESSAGE_QUEUE_STORE');
    });
  });

  describe('createMessageStore', () => {
    it('does not silently use cached memory when transactional delivery is requested', async () => {
      const cached = await createMessageStore();
      await expect(createMessageStore({ kind: 'ddb-v2' })).rejects.toThrow('legacy adapters cannot be mixed');
      await cached.shutdown();
    });

    it('closes a partially initialized store when opening it fails', async () => {
      const raw = makeStubClient();
      jest.spyOn(raw, 'send').mockRejectedValue(new Error('injected init failure'));
      const closed = jest.spyOn(raw, 'destroy');
      await expect(createMessageStore({ kind: 'ddb', ddb: { clientOverride: raw } })).rejects.toThrow('injected init failure');
      expect(closed).toHaveBeenCalledTimes(1);
    });

    it('returns InMemoryMessageStore by default', async () => {
      const store = await createMessageStore({ forceNew: true });
      expect(store).toBeInstanceOf(InMemoryMessageStore);
      await store.shutdown();
    });

    it('returns DdbMessageStore when kind=ddb', async () => {
      const store = await createMessageStore({
        kind: 'ddb',
        forceNew: true,
        ddb: { clientOverride: makeStubClient() },
      });
      expect(store).toBeInstanceOf(DdbMessageStore);
      await store.shutdown();
    });

    it('returns the same singleton across calls when forceNew is false', async () => {
      const a = await createMessageStore();
      const b = await createMessageStore();
      expect(a).toBe(b);
      await a.shutdown();
    });

    it('returns a fresh instance when forceNew is true', async () => {
      const a = await createMessageStore();
      const b = await createMessageStore({ forceNew: true });
      expect(a).not.toBe(b);
      await a.shutdown();
      await b.shutdown();
    });

    it('honors env var when no explicit kind', async () => {
      process.env.MESSAGE_QUEUE_STORE = 'ddb';
      const store = await createMessageStore({
        forceNew: true,
        ddb: { clientOverride: makeStubClient() },
      });
      expect(store).toBeInstanceOf(DdbMessageStore);
      await store.shutdown();
    });
  });

  describe('createLeaseStore', () => {
    it('returns InMemoryLeaseStore by default', async () => {
      const store = await createLeaseStore({ forceNew: true });
      expect(store).toBeInstanceOf(InMemoryLeaseStore);
      await store.shutdown();
    });

    it('returns DdbLeaseStore when kind=ddb', async () => {
      const store = await createLeaseStore({ kind: 'ddb', forceNew: true });
      expect(store).toBeInstanceOf(DdbLeaseStore);
      await store.shutdown();
    });

    it('caches a singleton when forceNew is false', async () => {
      const a = await createLeaseStore();
      const b = await createLeaseStore();
      expect(a).toBe(b);
      await a.shutdown();
    });
  });

  describe('createDlqStore', () => {
    it('returns InMemoryDlqStore by default', async () => {
      const store = await createDlqStore({ forceNew: true });
      expect(store).toBeInstanceOf(InMemoryDlqStore);
      await store.shutdown();
    });

    it('returns DdbDlqStore when kind=ddb', async () => {
      const store = await createDlqStore({ kind: 'ddb', forceNew: true });
      expect(store).toBeInstanceOf(DdbDlqStore);
      await store.shutdown();
    });
  });

  describe('createQueueMetadataStore', () => {
    it('returns InMemoryQueueMetadataStore by default', async () => {
      const store = await createQueueMetadataStore({ forceNew: true });
      expect(store).toBeInstanceOf(InMemoryQueueMetadataStore);
      await store.shutdown();
    });

    it('returns DdbQueueMetadataStore when kind=ddb', async () => {
      const store = await createQueueMetadataStore({ kind: 'ddb', forceNew: true });
      expect(store).toBeInstanceOf(DdbQueueMetadataStore);
      await store.shutdown();
    });
  });

  describe('createConsumerOffsetStore', () => {
    it('returns InMemoryConsumerOffsetStore by default', async () => {
      const store = await createConsumerOffsetStore({ forceNew: true });
      expect(store).toBeInstanceOf(InMemoryConsumerOffsetStore);
      await store.shutdown();
    });

    it('returns DdbConsumerOffsetStore when kind=ddb', async () => {
      const store = await createConsumerOffsetStore({ kind: 'ddb', forceNew: true });
      expect(store).toBeInstanceOf(DdbConsumerOffsetStore);
      await store.shutdown();
    });
  });

  describe('_resetMessageStoreCache', () => {
    it('drops all cached singletons so the next call returns a fresh instance', async () => {
      const a = await createMessageStore();
      _resetMessageStoreCache();
      const b = await createMessageStore();
      expect(a).not.toBe(b);
      await a.shutdown();
      await b.shutdown();
    });
  });
});

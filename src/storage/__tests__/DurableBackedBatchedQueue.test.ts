// Unit tests for DurableBackedBatchedQueue.
//
// Verifies the durable-persist/delete semantics layered on top of
// InMemoryBatchedQueue. The MessageStore is fully stubbed so no I/O occurs.

import { jest } from '@jest/globals';
import type { Envelope } from 'distributed-core/messaging-queue';
import { DurableBackedBatchedQueue } from '../DurableBackedBatchedQueue.js';
import type { MessageStore } from '../MessageStore.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function makeEnvelope(id: string, body: unknown = {}): Envelope<unknown> {
  return { id, body, attributes: {}, enqueuedAtMs: Date.now(), attemptCount: 0 };
}

function makeStore(): jest.Mocked<MessageStore> {
  return {
    init: jest.fn<() => Promise<void>>().mockResolvedValue(undefined),
    shutdown: jest.fn<() => Promise<void>>().mockResolvedValue(undefined),
    listQueueNames: jest.fn<() => Promise<string[]>>().mockResolvedValue([]),
    putQueueConfig: jest.fn<(...args: any[]) => Promise<void>>().mockResolvedValue(undefined),
    getQueueConfig: jest.fn<(...args: any[]) => Promise<any>>().mockResolvedValue(null),
    deleteQueue: jest.fn<(...args: any[]) => Promise<void>>().mockResolvedValue(undefined),
    putMessage: jest.fn<(...args: any[]) => Promise<void>>().mockResolvedValue(undefined),
    putMessageBatch: jest.fn<(...args: any[]) => Promise<void>>().mockResolvedValue(undefined),
    deleteMessage: jest.fn<(...args: any[]) => Promise<void>>().mockResolvedValue(undefined),
    loadPending: jest.fn<(...args: any[]) => Promise<Envelope<unknown>[]>>().mockResolvedValue([]),
    approximateMessageCount: jest.fn<(...args: any[]) => Promise<number>>().mockResolvedValue(0),
  } as unknown as jest.Mocked<MessageStore>;
}

function makeQueue(store: MessageStore, skipPersistOnEnqueue = false) {
  return new DurableBackedBatchedQueue({
    store,
    queueName: 'test-q',
    skipPersistOnEnqueue,
  });
}

/** Lease options for InMemoryBatchedQueue.leaseBatch. */
const leaseOpts = () => ({ maxMessages: 10, durationMs: 5000, nowMs: Date.now() });

// ---------------------------------------------------------------------------

describe('DurableBackedBatchedQueue', () => {
  // ---- hydrateFromStore ---------------------------------------------------

  describe('hydrateFromStore', () => {
    it('returns 0 and does not enqueue when store is empty', async () => {
      const store = makeStore();
      store.loadPending.mockResolvedValueOnce([]);
      const q = makeQueue(store);
      const count = await q.hydrateFromStore();
      expect(count).toBe(0);
      expect(q.pendingCount()).toBe(0);
    });

    it('loads pending envelopes into the in-memory queue', async () => {
      const store = makeStore();
      const envs = [makeEnvelope('e1'), makeEnvelope('e2')];
      store.loadPending.mockResolvedValueOnce(envs);
      const q = makeQueue(store);
      const count = await q.hydrateFromStore();
      expect(count).toBe(2);
      expect(q.pendingCount()).toBe(2);
    });

    it('does NOT call putMessageBatch during hydration (suspend flag)', async () => {
      const store = makeStore();
      store.loadPending.mockResolvedValueOnce([makeEnvelope('e1')]);
      const q = makeQueue(store);
      await q.hydrateFromStore();
      expect(store.putMessageBatch).not.toHaveBeenCalled();
    });

    it('resumes normal persist after hydration', async () => {
      const store = makeStore();
      store.loadPending.mockResolvedValueOnce([makeEnvelope('e1')]);
      const q = makeQueue(store);
      await q.hydrateFromStore();
      await q.enqueueBatch([makeEnvelope('e2')]);
      expect(store.putMessageBatch).toHaveBeenCalledTimes(1);
    });
  });

  // ---- enqueueBatch -------------------------------------------------------

  describe('enqueueBatch', () => {
    it('calls putMessageBatch with queueName and envelopes', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      await q.enqueueBatch([makeEnvelope('e1')]);
      expect(store.putMessageBatch).toHaveBeenCalledTimes(1);
      expect(store.putMessageBatch).toHaveBeenCalledWith(
        'test-q',
        expect.arrayContaining([expect.objectContaining({ id: 'e1' })]),
      );
    });

    it('adds envelopes to the in-memory pending queue', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      await q.enqueueBatch([makeEnvelope('e1'), makeEnvelope('e2')]);
      expect(q.pendingCount()).toBe(2);
    });

    it('skips putMessageBatch when skipPersistOnEnqueue=true', async () => {
      const store = makeStore();
      const q = makeQueue(store, true);
      await q.enqueueBatch([makeEnvelope('e1')]);
      expect(store.putMessageBatch).not.toHaveBeenCalled();
    });

    it('returns accepted ids from BatchEnqueueResult', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      const result = await q.enqueueBatch([makeEnvelope('e1'), makeEnvelope('e2')]);
      const ids = result.accepted.map((a) => a.id);
      expect(ids).toContain('e1');
      expect(ids).toContain('e2');
    });

    it('putMessageBatch is called before in-memory enqueue (persist-first invariant)', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      // Verify ordering: when putMessageBatch fires, the item must not yet be in
      // the in-memory pending queue (pendingCount == 0). After enqueueBatch returns
      // it is 1. This avoids mutating the shared prototype chain.
      let pendingCountDuringStore = -1;
      store.putMessageBatch.mockImplementationOnce(async () => {
        pendingCountDuringStore = q.pendingCount();
      });
      await q.enqueueBatch([makeEnvelope('e1')]);
      expect(pendingCountDuringStore).toBe(0); // store called before memory enqueue
      expect(q.pendingCount()).toBe(1);         // memory enqueue ran after
    });
  });

  // ---- completeBatch ------------------------------------------------------

  describe('completeBatch', () => {
    it('deletes completed messages from the store', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      await q.enqueueBatch([makeEnvelope('e1'), makeEnvelope('e2')]);
      const leases = await q.leaseBatch('worker-1', { ...leaseOpts(), maxMessages: 2 });
      store.putMessageBatch.mockClear();

      await q.completeBatch(leases);
      expect(store.deleteMessage).toHaveBeenCalledWith('test-q', 'e1', expect.any(Number));
      expect(store.deleteMessage).toHaveBeenCalledWith('test-q', 'e2', expect.any(Number));
    });

    it('retains the lease after a durable delete error and allows retry', async () => {
      const store = makeStore();
      store.deleteMessage.mockRejectedValue(new Error('DDB timeout'));
      const q = makeQueue(store);
      await q.enqueueBatch([makeEnvelope('e1')]);
      const leases = await q.leaseBatch('w', leaseOpts());
      expect((await q.completeBatch(leases)).completed).toEqual([]);
      expect(q.inflightCount()).toBe(1);
      store.deleteMessage.mockResolvedValue(undefined);
      expect((await q.completeBatch(leases)).completed).toEqual(['e1']);
      expect(q.inflightCount()).toBe(0);
    });

    it('returns BatchCompleteResult with completed ids', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      await q.enqueueBatch([makeEnvelope('e1')]);
      const leases = await q.leaseBatch('w', leaseOpts());
      const result = await q.completeBatch(leases);
      expect(result.completed).toContain('e1');
    });
  });

  // ---- nackBatch ----------------------------------------------------------

  describe('nackBatch', () => {
    it('does NOT delete from store when retry=true (default)', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      await q.enqueueBatch([makeEnvelope('e1')]);
      const leases = await q.leaseBatch('w', leaseOpts());
      store.putMessageBatch.mockClear();

      await q.nackBatch(leases, { retry: true });
      expect(store.deleteMessage).not.toHaveBeenCalled();
    });

    it('deletes from store when retry=false (DLQ-routed)', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      await q.enqueueBatch([makeEnvelope('e1')]);
      const leases = await q.leaseBatch('w', leaseOpts());
      store.putMessageBatch.mockClear();

      await q.nackBatch(leases, { retry: false });
      expect(store.deleteMessage).toHaveBeenCalledWith('test-q', 'e1', expect.any(Number));
    });

    it('keeps a failed nack-no-retry lease available for retry', async () => {
      const store = makeStore();
      store.deleteMessage.mockRejectedValue(new Error('DDB timeout'));
      const q = makeQueue(store);
      await q.enqueueBatch([makeEnvelope('e1')]);
      const leases = await q.leaseBatch('w', leaseOpts());
      expect((await q.nackBatch(leases, { retry: false })).completed).toEqual([]);
      expect(q.inflightCount()).toBe(1);
    });

    it('re-enqueues message on retry=true (visible in pendingCount)', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      await q.enqueueBatch([makeEnvelope('e1')]);
      const leases = await q.leaseBatch('w', leaseOpts());
      expect(q.pendingCount()).toBe(0);
      store.putMessageBatch.mockClear();

      await q.nackBatch(leases, { retry: true });
      expect(q.pendingCount()).toBe(1);
    });
  });

  // ---- leaseBatch ---------------------------------------------------------

  describe('leaseBatch', () => {
    it('returns leases for pending messages', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      await q.enqueueBatch([makeEnvelope('e1'), makeEnvelope('e2')]);
      const leases = await q.leaseBatch('w', { ...leaseOpts(), maxMessages: 1 });
      expect(leases).toHaveLength(1);
      expect(leases[0]!.envelope.id).toBe('e1');
    });

    it('returns empty array when queue is empty', async () => {
      const store = makeStore();
      const q = makeQueue(store);
      const leases = await q.leaseBatch('w', leaseOpts());
      expect(leases).toHaveLength(0);
    });
  });
});

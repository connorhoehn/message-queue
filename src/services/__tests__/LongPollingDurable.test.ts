// LongPollingDurable.test.ts — long-poll wake-up parity tests for the
// DDB-backed (DurableBackedBatchedQueue) path.
//
// CASE B confirmed: QueueInstance is the single unified class for both memory
// and DDB backends. The DDB store is wired in via DurableBackedBatchedQueue,
// which extends InMemoryBatchedQueue and delegates persistence to a MessageStore
// implementation. The waitEmitter / waitForMessage / tryReceiveBatch pattern
// in QueueInstance runs identically regardless of which store is injected.
//
// Test approach: use a TrackedMessageStore (wraps InMemoryMessageStore and
// tracks durable persistence calls) so we can verify DurableBackedBatchedQueue
// is in the hot path — confirming the DDB-backed code path — while avoiding a
// live DDB connection. A live DDB-local test would be identical at the
// QueueInstance level; the only difference is the store's network I/O, which
// is already covered by separate DdbMessageStore unit tests.
//
// Cross-node limitation: the in-process EventEmitter only wakes pollers on the
// SAME node. A true cross-node wake requires DDB Streams or a Redis pub/sub.
// This is by design: parity with the memory adapter is the goal here; cross-
// node wakes are deferred to a future wave.

import { QueueInstance } from '../QueueInstance.js';
import type { QueueConfiguration } from '../../types/index.js';
import { DurableBackedBatchedQueue } from '../../storage/DurableBackedBatchedQueue.js';
import type { MessageStore } from '../../storage/MessageStore.js';
import { InMemoryMessageStore } from '../../storage/InMemoryMessageStore.js';
import type { Envelope } from 'distributed-core/messaging-queue';
import type { QueueConfiguration as QueueConfig } from '../../types/index.js';

// ---------------------------------------------------------------------------
// TrackedMessageStore: wraps InMemoryMessageStore and counts write calls so
// tests can confirm the DurableBackedBatchedQueue path is exercised.
// ---------------------------------------------------------------------------
class TrackedMessageStore implements MessageStore {
  readonly inner = new InMemoryMessageStore();
  putBatchCallCount = 0;
  deleteMsgCallCount = 0;

  async init(): Promise<void> { return this.inner.init(); }
  async shutdown(): Promise<void> { return this.inner.shutdown(); }
  async putQueueConfig(config: QueueConfig): Promise<void> { return this.inner.putQueueConfig(config); }
  async getQueueConfig(queueName: string): Promise<QueueConfig | null> { return this.inner.getQueueConfig(queueName); }
  async listQueueNames(): Promise<string[]> { return this.inner.listQueueNames(); }
  async deleteQueue(queueName: string): Promise<void> { return this.inner.deleteQueue(queueName); }
  async putMessage(queueName: string, envelope: Envelope<unknown>): Promise<void> {
    return this.inner.putMessage(queueName, envelope);
  }
  async putMessageBatch(queueName: string, envelopes: ReadonlyArray<Envelope<unknown>>): Promise<void> {
    this.putBatchCallCount++;
    return this.inner.putMessageBatch(queueName, envelopes);
  }
  async deleteMessage(queueName: string, envelopeId: string): Promise<void> {
    this.deleteMsgCallCount++;
    return this.inner.deleteMessage(queueName, envelopeId);
  }
  async loadPending(queueName: string): Promise<Envelope<unknown>[]> {
    return this.inner.loadPending(queueName);
  }
  async approximateMessageCount(queueName: string): Promise<number> {
    return this.inner.approximateMessageCount(queueName);
  }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function makeConfig(overrides: Partial<QueueConfiguration> = {}): QueueConfiguration {
  return {
    queue_name: 'durable-lp-test',
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 345600,
    max_message_size_bytes: 262144,
    fifo_queue: false,
    content_based_deduplication: false,
    ...overrides,
  };
}

/**
 * Build a QueueInstance backed by a DurableBackedBatchedQueue whose store is
 * the supplied TrackedMessageStore. This is the DDB-alike path — only the
 * network transport differs from a real DdbMessageStore.
 */
function makeQueueInstance(
  store: TrackedMessageStore,
  configOverrides: Partial<QueueConfiguration> = {},
): QueueInstance {
  const config = makeConfig(configOverrides);
  const batchedQueue = new DurableBackedBatchedQueue({
    store,
    queueName: config.queue_name,
  });
  return new QueueInstance(config, batchedQueue);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('Long Polling — DurableBackedBatchedQueue (DDB-backed path)', () => {
  let store: TrackedMessageStore;
  let queue: QueueInstance;

  beforeEach(() => {
    store = new TrackedMessageStore();
    queue = makeQueueInstance(store);
  });

  afterEach(async () => {
    await queue.shutdown();
  });

  // -------------------------------------------------------------------------
  // 1. Immediate wake-up when send arrives during a parked long poll
  // -------------------------------------------------------------------------
  it('wakes a parked long-poll when a message is enqueued via the durable path', async () => {
    const startMs = Date.now();

    // Park a poller with 5 s wait.
    const receivePromise = queue.receiveMessage({
      queue_name: 'durable-lp-test',
      wait_time_seconds: 5,
    });

    // Enqueue after 800 ms — well before the 5 s timeout.
    setTimeout(() => {
      queue.sendMessage({
        queue_name: 'durable-lp-test',
        message_body: 'durable-wake',
      });
    }, 800);

    const result = await receivePromise;
    const elapsedMs = Date.now() - startMs;

    expect(result.messages).toHaveLength(1);
    expect(result.messages[0].body).toBe('durable-wake');
    // Should arrive ~800 ms after the send, not the full 5 s.
    expect(elapsedMs).toBeGreaterThanOrEqual(700);
    expect(elapsedMs).toBeLessThan(2500);
    // Confirm the DurableBackedBatchedQueue persisted the message.
    expect(store.putBatchCallCount).toBeGreaterThanOrEqual(1);
  }, 10_000);

  // -------------------------------------------------------------------------
  // 2. Timeout path — no message arrives; returns [] after wait expires
  // -------------------------------------------------------------------------
  it('returns [] after wait_time_seconds when no message arrives (durable store)', async () => {
    const startMs = Date.now();

    const result = await queue.receiveMessage({
      queue_name: 'durable-lp-test',
      wait_time_seconds: 2,
    });
    const elapsedMs = Date.now() - startMs;

    expect(result.messages).toHaveLength(0);
    // Should have waited close to 2 s.
    expect(elapsedMs).toBeGreaterThanOrEqual(1900);
    expect(elapsedMs).toBeLessThan(2700);
    // Nothing was enqueued, so durable store should have zero puts.
    expect(store.putBatchCallCount).toBe(0);
  });

  // -------------------------------------------------------------------------
  // 3. Shutdown wakes all parked pollers early
  // -------------------------------------------------------------------------
  it('resolves parked pollers with [] on shutdown (durable store)', async () => {
    const startMs = Date.now();

    const receivePromise = queue.receiveMessage({
      queue_name: 'durable-lp-test',
      wait_time_seconds: 5,
    });

    // Shutdown after 300 ms — before the 5 s timeout.
    setTimeout(async () => {
      await queue.shutdown();
    }, 300);

    const result = await receivePromise;
    const elapsedMs = Date.now() - startMs;

    expect(result.messages).toHaveLength(0);
    // Should resolve well before the 5 s wait.
    expect(elapsedMs).toBeLessThan(1500);
  }, 8_000);

  // -------------------------------------------------------------------------
  // 4. Immediate return when the queue already has messages (hot-path guard)
  // -------------------------------------------------------------------------
  it('returns immediately when messages are already in the durable queue', async () => {
    await queue.sendMessage({
      queue_name: 'durable-lp-test',
      message_body: 'pre-enqueued',
    });

    const startMs = Date.now();
    const result = await queue.receiveMessage({
      queue_name: 'durable-lp-test',
      wait_time_seconds: 5,
    });
    const elapsedMs = Date.now() - startMs;

    expect(result.messages).toHaveLength(1);
    expect(result.messages[0].body).toBe('pre-enqueued');
    // Hot path — must not wait even though wait_time_seconds is large.
    expect(elapsedMs).toBeLessThan(500);
    // One send = one durable put.
    expect(store.putBatchCallCount).toBe(1);
  }, 8_000);
});

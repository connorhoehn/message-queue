// DurableBackedBatchedQueue — composes an in-memory BatchedQueue with a
// MessageStore, so:
//   - enqueueBatch persists durably, THEN enqueues in memory.
//   - completeBatch commits durable deletion BEFORE releasing the lease.
//   - nackBatch leaves the durable copy in place (retry survives crash).
//
// Implements BatchedQueue<T, BatchLease<T>>. We extend InMemoryBatchedQueue
// rather than re-implement from scratch so:
//   - private pending/inflight bookkeeping stays correct (QueueInstance
//     reaches into `bq.pending` and `bq.inflight` for FIFO scan + lease
//     expiry sweep; same fields are present).
//   - sweepExpiredLeases / asSubscribableQueue / pendingCount /
//     inflightCount / inspectPending continue to work for free.
//
// **Phase 1 invariants preserved:** when MessageStore is the no-op
// InMemoryMessageStore, behavior is byte-identical to plain
// InMemoryBatchedQueue.

import {
  type BatchEnqueueResult,
  type BatchLease,
  type BatchLeaseOptions,
  type Envelope,
  InMemoryBatchedQueue,
  type InMemoryBatchedQueueOptions,
} from 'distributed-core/messaging-queue';
import logger from '../logger.js';
import type { MessageStore } from './MessageStore.js';

export interface DurableBackedBatchedQueueOptions extends Omit<InMemoryBatchedQueueOptions, 'beforeRemove'> {
  store: MessageStore;
  queueName: string;
  /** Skip durable persistence on enqueue (used during boot-hydration replay). */
  skipPersistOnEnqueue?: boolean;
}

export class DurableBackedBatchedQueue<T> extends InMemoryBatchedQueue<T> {
  private readonly store: MessageStore;
  private readonly queueName: string;
  private suspendDurablePersistOnEnqueue = false;

  constructor(opts: DurableBackedBatchedQueueOptions) {
    super({ ...opts, beforeRemove: id => opts.store.deleteMessage(opts.queueName, id, sentAt(id)) });
    const state = this as unknown as {
      inflight: Map<string, BatchLease<T>>;
      pending: Array<Envelope<T>>;
    };
    // The store files a message under its send time; without it a delete has
    // to search the whole queue.
    const sentAt = (id: string): number | undefined =>
      (state.inflight.get(id)?.envelope ?? state.pending.find((env) => env.id === id))?.enqueuedAtMs;
    this.store = opts.store;
    this.queueName = opts.queueName;
    this.suspendDurablePersistOnEnqueue = opts.skipPersistOnEnqueue ?? false;
  }

  /**
   * Re-hydrate the in-memory pending queue from the durable store. Call
   * once at boot per queue; subsequent enqueues persist normally. Messages
   * whose delay has not passed go to `onDelayed` instead, when given.
   */
  async hydrateFromStore(onDelayed?: (envelope: Envelope<T>) => void): Promise<number> {
    const stored = (await this.store.loadPending(this.queueName)) as Envelope<T>[];
    if (stored.length === 0) return 0;
    const now = Date.now();
    const pending: Envelope<T>[] = [];
    for (const envelope of stored) {
      if (onDelayed && (envelope.delayUntilMs ?? 0) > now) onDelayed(envelope);
      else pending.push(envelope);
    }
    this.suspendDurablePersistOnEnqueue = true;
    try {
      await super.enqueueBatch(pending);
    } finally {
      this.suspendDurablePersistOnEnqueue = false;
    }
    logger.info(
      { queue: this.queueName, count: stored.length },
      'DurableBackedBatchedQueue hydrated pending messages from store',
    );
    return stored.length;
  }

  override async enqueueBatch(
    envs: ReadonlyArray<Envelope<T>>,
  ): Promise<BatchEnqueueResult> {
    if (!this.suspendDurablePersistOnEnqueue) {
      // Persist FIRST so a crash mid-enqueue either leaves the message
      // unsaved (caller errors) or saved-but-not-enqueued (replayed on
      // boot).
      await this.store.putMessageBatch(
        this.queueName,
        envs as ReadonlyArray<Envelope<unknown>>,
      );
    }
    return super.enqueueBatch(envs);
  }

  /** Durable write only: the message is accepted but not yet receivable. */
  async persist(envs: ReadonlyArray<Envelope<T>>): Promise<void> {
    await this.store.putMessageBatch(this.queueName, envs as ReadonlyArray<Envelope<unknown>>);
  }

  /** Make messages receivable whose durable row `persist` already wrote. */
  async enqueuePersisted(envs: ReadonlyArray<Envelope<T>>): Promise<BatchEnqueueResult> {
    return super.enqueueBatch(envs);
  }

  override async leaseBatch(
    workerId: string,
    opts: BatchLeaseOptions,
  ): Promise<ReadonlyArray<BatchLease<T>>> {
    // Leasing is in-memory only in Phase 1 (durability of lease state is
    // Phase 2). Just delegate.
    return super.leaseBatch(workerId, opts);
  }
}

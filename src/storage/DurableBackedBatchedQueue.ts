// DurableBackedBatchedQueue — composes an in-memory BatchedQueue with a
// MessageStore, so:
//   - enqueueBatch persists durably, THEN enqueues in memory.
//   - completeBatch deletes durably AFTER completing in memory.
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
  type BatchCompleteResult,
  type BatchEnqueueResult,
  type BatchLease,
  type BatchLeaseOptions,
  type BatchNackOptions,
  type Envelope,
  InMemoryBatchedQueue,
  type InMemoryBatchedQueueOptions,
} from 'distributed-core/messaging-queue';
import logger from '../logger.js';
import type { MessageStore } from './MessageStore.js';

export interface DurableBackedBatchedQueueOptions extends InMemoryBatchedQueueOptions {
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
    super(opts);
    this.store = opts.store;
    this.queueName = opts.queueName;
    this.suspendDurablePersistOnEnqueue = opts.skipPersistOnEnqueue ?? false;
  }

  /**
   * Re-hydrate the in-memory pending queue from the durable store. Call
   * once at boot per queue; subsequent enqueues persist normally.
   */
  async hydrateFromStore(): Promise<number> {
    const pending = await this.store.loadPending(this.queueName);
    if (pending.length === 0) return 0;
    this.suspendDurablePersistOnEnqueue = true;
    try {
      await super.enqueueBatch(pending as ReadonlyArray<Envelope<T>>);
    } finally {
      this.suspendDurablePersistOnEnqueue = false;
    }
    logger.info(
      { queue: this.queueName, count: pending.length },
      'DurableBackedBatchedQueue hydrated pending messages from store',
    );
    return pending.length;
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

  override async completeBatch(
    leases: ReadonlyArray<BatchLease<T>>,
  ): Promise<BatchCompleteResult> {
    const result = await super.completeBatch(leases);
    // Only delete envelopes that were actually completed; in-flight
    // failures (worker-mismatch etc.) leave the durable copy intact for
    // safe retry.
    for (const id of result.completed) {
      try {
        await this.store.deleteMessage(this.queueName, id);
      } catch (err) {
        logger.warn(
          { queue: this.queueName, id, err },
          'Durable deleteMessage failed; will be reaped by TTL',
        );
      }
    }
    return result;
  }

  override async nackBatch(
    leases: ReadonlyArray<BatchLease<T>>,
    opts?: BatchNackOptions,
  ): Promise<BatchCompleteResult> {
    const retry = opts?.retry ?? true;
    const result = await super.nackBatch(leases, opts);
    if (!retry) {
      // Caller is dropping these (e.g. DLQ-routed). Delete durably so
      // they don't re-appear on boot.
      for (const id of result.completed) {
        try {
          await this.store.deleteMessage(this.queueName, id);
        } catch (err) {
          logger.warn(
            { queue: this.queueName, id, err },
            'Durable deleteMessage (nack-no-retry) failed; TTL will reap',
          );
        }
      }
    }
    return result;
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

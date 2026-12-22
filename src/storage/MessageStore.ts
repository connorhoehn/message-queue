// MessageStore — pluggable durable persistence floor for queue config +
// message bodies (MQ-Phase 1).
//
// **Scope (Phase 1):** owns "the bytes survive a restart" and "the queue
// exists across restarts". Does NOT own visibility-timeout / lease /
// receipt-handle / DLQ bookkeeping — those stay in QueueInstance + the
// in-memory BatchedQueue runtime engine (Phases 2 + 3 will port them).
//
// Why the split: the existing QueueInstance code reads private state on
// the BatchedQueue (`bq.pending`, `bq.inflight`) for FIFO scanning + lease
// expiry sweep. Phase 1's job is the durability floor; deep semantic
// rework belongs in Phase 2.
//
// Wiring shape:
//   - On `sendMessage` -> envelope persisted to MessageStore THEN pushed
//     to in-memory BatchedQueue. Crash before push = message replayed on
//     boot from store (loadPending). Crash after push but before delete =
//     same.
//   - On `completeBatch` (deleteMessage path) -> deleted from
//     MessageStore (durable ack).
//   - On `nackBatch` retry -> stays in store (replayed if process dies).
//   - On boot -> `MessageStore.listQueues()` + `loadPending(queueName)`
//     re-hydrates queues + pending messages into in-memory BatchedQueue.
//
// Lease state itself (which worker holds which envelope) is NOT durable
// in Phase 1. If the process restarts while a lease is held, on boot the
// envelope is loaded back as pending — at-least-once delivery, the
// in-flight consumer will see a deleteMessage failure when it tries to
// ack the lost lease (which is OK; the next consumer redelivers).

import type { Envelope } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../types/index.js';

/**
 * Pluggable durable store for queue config + message bodies.
 * Implementations: InMemoryMessageStore (default, no-op),
 * DdbMessageStore (Phase 1 production target).
 */
export interface MessageStore {
  /** One-time async init (open DDB client, verify table, etc). */
  init(): Promise<void>;

  /** Optional shutdown (close clients, flush, etc). */
  shutdown(): Promise<void>;

  /** Bounded dependency probe; must not scan message bodies. */
  checkReady?(): Promise<void>;

  // -- queue config persistence ---------------------------------------------

  /**
   * Persist queue configuration. Idempotent — if a queue with the same
   * name + config already exists, this should succeed silently. If a
   * queue with the same name but DIFFERENT config exists, behavior is
   * impl-defined (current QueueService.ensureQueue does the diff before
   * calling store).
   */
  putQueueConfig(config: QueueConfiguration): Promise<void>;

  /** Load a queue config by name. Returns null if absent. */
  getQueueConfig(queueName: string): Promise<QueueConfiguration | null>;

  /** List all persisted queue names. Used at boot for hydration. */
  listQueueNames(): Promise<string[]>;

  /** Remove the queue config + all its persisted messages. */
  deleteQueue(queueName: string): Promise<void>;

  // -- message body persistence ---------------------------------------------

  /**
   * Persist a single envelope into the queue's durable store. Called
   * BEFORE the envelope is pushed to the in-memory BatchedQueue, so a
   * crash mid-write either leaves the message unsaved (caller gets the
   * error) or saved-but-not-enqueued (recovered on boot).
   */
  putMessage(queueName: string, envelope: Envelope<unknown>): Promise<void>;

  /**
   * Persist N envelopes at once. Default impl can call putMessage in a
   * loop; DDB impl should use BatchWriteItem (up to 25 per call) for
   * throughput.
   */
  putMessageBatch(queueName: string, envelopes: ReadonlyArray<Envelope<unknown>>): Promise<void>;

  /**
   * Delete one persisted envelope by id (durable ack). Idempotent — if
   * the message is already gone (double-delete), this is not an error.
   * `enqueuedAtMs` is the envelope's own value when the caller has it; a
   * store may use it to address the row directly.
   */
  deleteMessage(queueName: string, envelopeId: string, enqueuedAtMs?: number): Promise<void>;

  /**
   * Stream all pending envelopes for a queue, in roughly enqueue order.
   * Called on boot to re-hydrate the in-memory BatchedQueue.
   */
  loadPending(queueName: string): Promise<Envelope<unknown>[]>;

  // -- diagnostics ----------------------------------------------------------

  /** Roughly accurate approximate count of persisted messages. */
  approximateMessageCount(queueName: string): Promise<number>;
}

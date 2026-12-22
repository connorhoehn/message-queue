// QueueInstance — per-queue state wrapper around BatchedQueue
//
// =============================================================================
// Phase 4 (wave9-e): Consumer-Group Scaffold
// =============================================================================
// Consumer groups provide Kafka-style fan-out: multiple groups each see the
// same messages independently. Within a group, concurrent callers compete
// (competing-consumer semantics). Without a consumerGroupId, legacy single-
// stream competing-consumer behavior is preserved unchanged.
//
// Implementation: lazy per-group shadow queues (InMemoryBatchedQueue). When a
// message is enqueued into the main queue, it is also fanned out to every
// registered group's shadow queue. Groups register lazily on first receive.
//
// DEFERRED to future waves:
//   - DDB-backed per-group offset persistence (cross-restart resume). Today
//     groups are purely in-memory; a restart loses unconsumed group messages.
//   - Cross-node group coordination. Today groups are single-node-
//     authoritative; multi-node requires a distributed offset store or a
//     designated group coordinator node.
//   - Per-group DLQ semantics. Today max_receive_count is tracked globally
//     and only the main queue has a configured DLQ.
//   - Historical replay for late-registering groups. A group created after
//     messages were sent will not receive those messages; only messages
//     enqueued after group registration are fan-out'd.
// =============================================================================

import {
  type BatchedQueue,
  type Envelope,
  type BatchLease,
  type BatchCompleteResult,
  InMemoryBatchedQueue,
  InMemoryDedupStore,
  type DedupStore,
  InMemoryDelayedStore,
  type DelayedStore,
  DelayedSweeper,
  InMemoryDeadLetterQueue,
  type DeadLetterQueue,
} from 'distributed-core/messaging-queue';
import { DurableBackedBatchedQueue } from '../storage/DurableBackedBatchedQueue.js';
import { v4 as uuidv4 } from 'uuid';
import crypto from 'crypto';
import { gzip, gunzip } from 'zlib';
import { promisify } from 'util';
import { EventEmitter } from 'events';
import { withSpan, PeriodicSweep } from 'distributed-core';
import { type Span } from '@opentelemetry/api';
import logger from '../logger.js';
import { type MetricsPort, getDefaultMetricsPort } from './MetricsPort.js';
import { InMemoryLeaseStore } from '../storage/InMemoryLeaseStore.js';
import type { LeaseRecord, LeaseStore } from '../storage/LeaseStore.js';
import type { SchemaValidator } from './SchemaValidator.js';
import { FifoGroupLockManager } from './FifoGroupLockManager.js';

/**
 * Max long-poll wait time. Matches AWS SQS' 20s ceiling so consumers can
 * port their tuning unchanged. Anything larger is clamped silently — we
 * don't want a poorly-configured client to pin a server-side timer for
 * minutes.
 */
const MAX_WAIT_TIME_SECONDS = 20;

const gzipAsync = promisify(gzip);
const gunzipAsync = promisify(gunzip);
import type {
  QueueConfiguration,
  Message,
  SendMessageRequest,
  SendMessageResponse,
  SendMessageBatchRequest,
  SendMessageBatchResponse,
  SendMessageBatchResultEntry,
  BatchResultErrorEntry,
  ReceiveMessageRequest,
  ReceiveMessageResponse,
  DeleteMessageRequest,
  DeleteMessageResponse,
  ChangeMessageVisibilityRequest,
  ChangeMessageVisibilityResponse,
  GetQueueAttributesRequest,
  GetQueueAttributesResponse,
  PurgeQueueRequest,
  PurgeQueueResponse,
} from '../types/index.js';

export interface InternalMessage {
  message_id: string;
  body: string;
  attributes: Record<string, string>;
  system_attributes: Record<string, string>;
  md5_of_body: string;
  sent_timestamp: string;
  first_receive_timestamp?: string;
  approximate_receive_count: number;
  message_group_id?: string;
  message_deduplication_id?: string;
  sequence_number?: string;
}

interface ReceiptHandleEntry {
  lease: BatchLease<InternalMessage>;
  expiresAtMs: number;
  /**
   * Wall-clock ms when this receipt handle was minted (i.e., when the
   * message was leased to the consumer). Used on delete to observe
   * `mq_message_processing_duration_ms`. Absent only on entries
   * recovered cross-process from the durable LeaseStore (those skip
   * the histogram silently).
   */
  receivedAtMs?: number;
}

interface ProducerState {
  lastSequenceNumber: number;
  lastMessageId: string;
  lastActiveMs: number;
}

/** A FIFO deduplication id held by a send that has not been accepted yet. */
interface DedupReservation {
  dedupId: string;
  messageId: string;
}

const PRODUCER_STATE_TTL_MS = 300_000; // 5 minutes

/**
 * Minimal interface for the internal state that InMemoryBatchedQueue exposes
 * but BatchedQueue<T> does not. We cast through this instead of `any` so the
 * compiler catches shape changes in distributed-core.
 */
interface BatchedQueueInternalState<T = unknown> {
  inflight: Map<string, BatchLease<T>>;
  pending: Envelope<T>[] | undefined;
  pendingCount(): number;
  inflightCount(): number;
  isRemovalPending?(id: string): boolean;
}

/**
 * Safely cast a BatchedQueue to its internal state shape.
 * Returns undefined if the cast fails (e.g. a different implementation).
 */
function batchedQueueInternalState<T>(
  bq: BatchedQueue<T>,
): BatchedQueueInternalState | undefined {
  const candidate = bq as unknown as BatchedQueueInternalState;
  if (candidate && typeof candidate.pendingCount === 'function' && typeof candidate.inflightCount === 'function') {
    return candidate;
  }
  return undefined;
}

function assertBatchCompletion(result: BatchCompleteResult): void {
  if (result.failed.length > 0) {
    throw new Error(`Message completion failed: ${result.failed[0].reason}`);
  }
}

export class QueueInstance {
  private config: QueueConfiguration;
  private batchedQueue: BatchedQueue<InternalMessage>;
  private receiptHandles: Map<string, ReceiptHandleEntry> = new Map(); // receipt_handle -> {lease, expiresAtMs}
  // Handles this process rotated out (visibility extension) or handed back
  // (visibility 0), mapped to the expiry of their durable lease record. If the
  // lease-store release failed, that record is still live, and the
  // cross-process delete path would otherwise let the old handle delete the
  // message once it is pending again. Entries go once the record has expired
  // (the durable path refuses an expired record on its own).
  private retiredHandles: Map<string, number> = new Map();
  private sequenceCounter = 0;
  private lastPurgeTimestamp = 0;
  private dedupStore: DedupStore;
  private delayedStore: DelayedStore<InternalMessage>;
  private delayedSweeper: DelayedSweeper<InternalMessage>;
  private deadLetterQueue?: DeadLetterQueue<InternalMessage>;
  private readonly fifoLocks = new FifoGroupLockManager();
  private dlqCallback?: (envelope: Envelope<InternalMessage>) => Promise<void>;
  private readonly leaseSweep: PeriodicSweep;
  private isShuttingDown = false;
  private isDraining = false;
  private readonly leaseStore: LeaseStore;
  private readonly schemaValidator?: SchemaValidator;
  private readonly explicitMetrics?: MetricsPort;
  // Idempotent producer state: tracks last sequence per producer_id
  readonly producerStates = new Map<string, ProducerState>();

  // Phase 4 (wave9-e): per-group shadow queues for fan-out semantics.
  // Keyed by consumerGroupId. Created lazily on first receive call with a
  // given group id, or explicitly via registerConsumerGroup(). Messages are
  // fanned out to all registered groups at enqueue time (see fanOutToGroups).
  private readonly groupQueues = new Map<string, BatchedQueue<InternalMessage>>();
  // Per-group receipt handles, kept separate so group-A's handle space
  // doesn't collide with group-B's or the legacy (no-group) handle space.
  private readonly groupReceiptHandles = new Map<string, Map<string, ReceiptHandleEntry>>();
  // Index: receipt_handle -> groupId, for O(1) routing in deleteMessage.
  private readonly receiptHandleToGroup = new Map<string, string>();
  /**
   * Long-poll wake-ups. Listeners registered by `receiveMessage` when
   * the queue is empty and `wait_time_seconds > 0`. Emitted by
   * `sendMessage` after a non-delayed enqueue, and by the
   * `DelayedSweeper.onPromote` callback after a delayed message ages
   * into the main queue. The 'message-available' channel is the only
   * one we fire. We set a high `maxListeners` ceiling because each
   * concurrent long-poll request adds a listener — a busy gateway can
   * trivially have >10 in flight at once.
   */
  readonly waitEmitter: EventEmitter = new EventEmitter();

  // Append-only message log for replay. Bounded ring-buffer of MAX_REPLAY_LOG_SIZE
  // entries and MAX_REPLAY_LOG_BYTES; oldest entries are evicted at either cap. Each entry records
  // the original InternalMessage so replayMessages can re-enqueue by offset or
  // timestamp without needing a separate event log store.
  // The byte cap keeps a queue of large bodies from pinning gigabytes after
  // its messages were consumed.
  private static readonly MAX_REPLAY_LOG_SIZE = 10_000;
  private static readonly MAX_REPLAY_LOG_BYTES = 64 * 1024 * 1024;
  private readonly messageLog: Array<{ offset: number; message: InternalMessage; enqueuedAtMs: number; bytes: number }> = [];
  private messageLogBytes = 0;
  private logOffset = 0;

  /**
   * Read-only access to this queue's configuration. Used by
   * QueueService.ensureQueue() (Phase 4.1) to diff against an incoming
   * idempotent PUT request.
   */
  getConfig(): Readonly<QueueConfiguration> {
    return this.config;
  }

  // Lazy resolution mirrors AuditLog / ConsumerGroupManager /
  // WebSocketService — lets server/index.ts wire setDefaultMetricsPort
  // after this module is imported, without forcing every construction
  // site to pass a port explicitly.
  private get metrics(): MetricsPort {
    return this.explicitMetrics ?? getDefaultMetricsPort();
  }

  constructor(
    config: QueueConfiguration,
    batchedQueue: BatchedQueue<InternalMessage>,
    schemaValidator?: SchemaValidator | null,
    leaseStore?: LeaseStore,
    metrics?: MetricsPort,
  ) {
    this.config = config;
    this.batchedQueue = batchedQueue;
    this.leaseStore = leaseStore ?? new InMemoryLeaseStore();
    this.schemaValidator = schemaValidator ?? undefined;
    this.explicitMetrics = metrics;
    if (schemaValidator && config.message_schema) {
      // P4.2: propagate config-level enforce flag (default false =
      // advisory). Operators can flip to enforcement either at queue
      // creation via `message_schema_enforce: true` or later via
      // `PUT /queues/:name/schema?enforce=true`.
      schemaValidator.setSchema(config.queue_name, config.message_schema, {
        enforce: config.message_schema_enforce === true,
      });
    }
    this.dedupStore = new InMemoryDedupStore();
    this.delayedStore = new InMemoryDelayedStore();
    // Long-poll listeners are pooled per QueueInstance; the default
    // 10-listener ceiling would emit warnings under any real fan-out.
    this.waitEmitter.setMaxListeners(0);
    this.delayedSweeper = new DelayedSweeper({
      store: this.delayedStore,
      onPromote: async (env: Envelope<InternalMessage>) => {
        await this.enqueueAccepted([env]);
        // Fan-out delayed messages to group queues now that they have
        // aged into the active window (wave20-b).
        await this.fanOutToGroups(env);
        this.waitEmitter.emit('message-available');
        this.metrics.incrementDelayedMessagesPromoted();
      },
      onPromoteError: (err: unknown) => {
        logger.warn({ err, queue: this.config.queue_name }, 'Delayed message promotion failed; will retry');
        this.metrics.incrementDelayedSweeperErrors();
      },
      intervalMs: 1000,
      batchSize: 100,
    });
    // Start the sweeper
    this.delayedSweeper.start();

    // Start background lease expiry sweep (runs every 1s)
    this.leaseSweep = new PeriodicSweep({
      intervalMs: 1000,
      fn: () => this.recoverExpiredLeases(),
      onError: (err) => logger.warn({ err, queue: this.config.queue_name }, 'lease expiry sweep failed'),
    });
    this.leaseSweep.start();

    // Initialize DLQ if redrive policy configured
    if (config.redrive_policy) {
      this.deadLetterQueue = new InMemoryDeadLetterQueue({
        redriveSink: {
          enqueue: async (env: Envelope<InternalMessage>) => {
            await this.batchedQueue.enqueueBatch([env]);
          },
        },
      });
    }
  }

  async sendMessage(request: SendMessageRequest): Promise<SendMessageResponse> {
    return withSpan(
      'mq.queue.send',
      {
        'mq.queue_name': this.config.queue_name,
        'mq.message_size_bytes': Buffer.byteLength(request.message_body, 'utf8'),
        'mq.event_name': request.event_name,
        'mq.delay_seconds': request.delay_seconds,
        'mq.fifo': this.config.fifo_queue === true,
      },
      async () => {
        const reservations: DedupReservation[] = [];
        try {
          return await this.sendMessageImpl(request, reservations);
        } catch (err) {
          this.releaseDedup(reservations);
          throw err;
        }
      },
    );
  }

  /**
   * Give back the deduplication ids of messages that were not accepted, so the
   * producer's retry is not refused as a duplicate of nothing. If the failed
   * write did reach the store after all, the retry is a second copy after a
   * restart: at-least-once prefers that to losing the message.
   */
  private releaseDedup(reservations: DedupReservation[]): void {
    for (const { dedupId, messageId } of reservations) {
      if (this.dedupStore.get(dedupId) === messageId) this.dedupStore.invalidate(dedupId);
    }
  }

  /** Make accepted envelopes durable, delayed ones included (no-op in memory mode). */
  private async persist(envelopes: ReadonlyArray<Envelope<InternalMessage>>): Promise<void> {
    if (this.batchedQueue instanceof DurableBackedBatchedQueue) await this.batchedQueue.persist(envelopes);
  }

  /** Make already persisted envelopes receivable. */
  private enqueueAccepted(envelopes: ReadonlyArray<Envelope<InternalMessage>>) {
    return this.batchedQueue instanceof DurableBackedBatchedQueue
      ? this.batchedQueue.enqueuePersisted(envelopes)
      : this.batchedQueue.enqueueBatch(envelopes);
  }

  /** Hydration: put a stored message whose delay has not passed back on the timer. */
  restoreDelayed(envelope: Envelope<InternalMessage>): void {
    this.delayedStore.add(envelope);
  }

  private async sendMessageImpl(
    request: SendMessageRequest,
    reservations: DedupReservation[],
  ): Promise<SendMessageResponse> {
    if (this.isShuttingDown || this.isDraining) {
      throw new Error('Queue is shutting down');
    }

    const {
      message_body,
      message_attributes,
      delay_seconds,
      message_group_id,
      message_deduplication_id,
      producer_id,
      sequence_number,
    } = request;

    // Validate message size
    if (Buffer.byteLength(message_body, 'utf8') > this.config.max_message_size_bytes) {
      throw new Error('Message body exceeds max size');
    }

    // Schema validation (P4.2: only enforced when the queue has
    // opt-in enforcement enabled; advisory schemas are stored for
    // inspection but skipped on the send hot path).
    if (
      this.schemaValidator &&
      this.schemaValidator.isEnforcing &&
      this.schemaValidator.isEnforcing(this.config.queue_name)
    ) {
      const result = this.schemaValidator.validate(this.config.queue_name, message_body);
      if (!result.valid) {
        throw new Error(`SchemaValidationError: ${result.errors?.join(', ') ?? 'invalid'}`);
      }
    }

    // Validate FIFO requirements
    if (this.config.fifo_queue && !message_group_id) {
      throw new Error('message_group_id is required for FIFO queues');
    }

    // Idempotent producer — standard (non-FIFO) queues only
    if (producer_id !== undefined && sequence_number !== undefined && !this.config.fifo_queue) {
      this.evictExpiredProducerStates();
      const state = this.producerStates.get(producer_id);
      if (state) {
        if (sequence_number === state.lastSequenceNumber) {
          // Exact duplicate — return stable message_id without re-enqueuing
          return {
            message_id: state.lastMessageId,
            md5_of_message_body: crypto.createHash('md5').update(message_body).digest('hex'),
          };
        }
        if (sequence_number < state.lastSequenceNumber) {
          throw new Error(`OutOfOrderSequenceException: received ${sequence_number}, last was ${state.lastSequenceNumber}`);
        }
      }
    }

    // Generate message ID
    const message_id = uuidv4();

    // FIFO deduplication
    let dedup_id = message_deduplication_id;
    if (this.config.fifo_queue) {
      if (!dedup_id && this.config.content_based_deduplication) {
        dedup_id = crypto.createHash('md5').update(message_body).digest('hex');
      } else if (!dedup_id) {
        throw new Error('message_deduplication_id required when content_based_deduplication is false');
      }

      // Check deduplication store (5-minute window)
      const dedupResult = this.dedupStore.putIfAbsent(dedup_id, message_id, 300000);
      if (!dedupResult.reserved) {
        throw new Error('DuplicateMessage');
      }
      reservations.push({ dedupId: dedup_id, messageId: message_id });
    }

    // Check if compression requested (opt-in via message attribute)
    const shouldCompress =
      message_attributes?.EnableCompression?.string_value === 'true' ||
      message_attributes?.EnableCompression?.string_value === '1';

    let bodyToStore = message_body;
    let compressed = false;
    const originalSize = Buffer.byteLength(message_body, 'utf8');

    // Compress if requested and body > 10KB
    if (shouldCompress && originalSize > 10240) {
      const compressed_buffer = await gzipAsync(Buffer.from(message_body, 'utf8'));
      bodyToStore = compressed_buffer.toString('base64');
      compressed = true;
      const compressedSize = compressed_buffer.length;
      const ratio = originalSize / compressedSize;

      // Track compression metrics
      this.metrics.incrementCounter('mq_messages_compressed_total', 1);
      this.metrics.setGauge('mq_compression_ratio', ratio);

      logger.debug(
        { message_id, originalSize, compressedSize, ratio: ratio.toFixed(2) },
        'Message compressed'
      );
    }

    const md5_of_body = crypto.createHash('md5').update(message_body).digest('hex');
    const sent_timestamp = new Date().toISOString();

    const internalMessage: InternalMessage = {
      message_id,
      body: bodyToStore,
      attributes: message_attributes
        ? Object.fromEntries(
            Object.entries(message_attributes).map(([k, v]) => [
              k,
              v.string_value ?? v.binary_value?.toString('base64') ?? '',
            ])
          )
        : {},
      system_attributes: {
        SentTimestamp: Date.now().toString(),
        SenderId: 'system',
        ...(compressed && { Compressed: 'true' }),
        ...(request.event_name ? { EventName: request.event_name } : {}),
        ...(request.schema_version !== undefined
          ? { SchemaVersion: String(request.schema_version) }
          : {}),
      },
      md5_of_body,
      sent_timestamp,
      approximate_receive_count: 0,
      message_group_id,
      message_deduplication_id: dedup_id,
    };

    if (this.config.fifo_queue) {
      internalMessage.sequence_number = (++this.sequenceCounter).toString();
    }

    // Append to message log for replay support (offset-based and timestamp-based).
    const bytes = Buffer.byteLength(bodyToStore, 'utf8');
    this.messageLog.push({
      offset: this.logOffset++,
      message: internalMessage,
      enqueuedAtMs: Date.now(),
      bytes,
    });
    this.messageLogBytes += bytes;
    while (
      this.messageLog.length > QueueInstance.MAX_REPLAY_LOG_SIZE ||
      (this.messageLogBytes > QueueInstance.MAX_REPLAY_LOG_BYTES && this.messageLog.length > 1)
    ) {
      this.messageLogBytes -= this.messageLog.shift()!.bytes;
    }

    // Handle delay
    const effectiveDelay = delay_seconds ?? this.config.delay_seconds;
    const delayUntilMs = effectiveDelay > 0 ? Date.now() + effectiveDelay * 1000 : undefined;

    // Wrap in Envelope
    const envelope: Envelope<InternalMessage> = {
      id: message_id,
      body: internalMessage,
      attributes: internalMessage.attributes,
      enqueuedAtMs: Date.now(),
      attemptCount: 0,
      groupId: message_group_id,
      dedupKey: dedup_id,
      delayUntilMs,
    };

    // Route to delayed store or main queue
    if (delayUntilMs && delayUntilMs > Date.now()) {
      await this.persist([envelope]);
      this.delayedStore.add(envelope);
      reservations.length = 0;
      // Delayed messages don't wake long-poll waiters yet — the
      // DelayedSweeper.onPromote callback emits 'message-available'
      // when the delay elapses and the message lands in the main queue.
    } else {
      const result = await this.batchedQueue.enqueueBatch([envelope]);
      if (result.failed.length > 0) {
        throw new Error(result.failed[0].reason);
      }
      reservations.length = 0;
      // Phase 4: fan-out to per-group shadow queues (no-op when empty).
      await this.fanOutToGroups(envelope);
      // Wake any long-poll waiters parked in receiveMessage().
      this.waitEmitter.emit('message-available');
    }

    logger.debug({ message_id, queue: this.config.queue_name }, 'Message sent');

    // Record producer state after successful enqueue
    if (producer_id !== undefined && sequence_number !== undefined && !this.config.fifo_queue) {
      this.producerStates.set(producer_id, {
        lastSequenceNumber: sequence_number,
        lastMessageId: message_id,
        lastActiveMs: Date.now(),
      });
    }

    return {
      message_id,
      md5_of_message_body: md5_of_body,
      sequence_number: internalMessage.sequence_number,
    };
  }

  private evictExpiredProducerStates(): void {
    const now = Date.now();
    for (const [id, state] of this.producerStates) {
      if (now - state.lastActiveMs > PRODUCER_STATE_TTL_MS) {
        this.producerStates.delete(id);
      }
    }
  }

  async sendMessageBatch(request: SendMessageBatchRequest): Promise<SendMessageBatchResponse> {
    return withSpan(
      'mq.queue.send_batch',
      {
        'mq.queue_name': this.config.queue_name,
        'mq.batch_size': request.entries.length,
        'mq.fifo': this.config.fifo_queue === true,
      },
      async () => {
        const reservations: DedupReservation[] = [];
        try {
          return await this.sendMessageBatchImpl(request, reservations);
        } catch (err) {
          this.releaseDedup(reservations);
          throw err;
        }
      },
    );
  }

  private async sendMessageBatchImpl(
    request: SendMessageBatchRequest,
    reservations: DedupReservation[],
  ): Promise<SendMessageBatchResponse> {
    if (this.isShuttingDown || this.isDraining) {
      throw new Error('Queue is shutting down');
    }

    const successful: SendMessageBatchResultEntry[] = [];
    const failed: BatchResultErrorEntry[] = [];
    const delayed: Array<Envelope<InternalMessage>> = [];
    const immediateItems: Array<{
      id: string;
      envelope: Envelope<InternalMessage>;
      md5: string;
      seqNum?: string;
    }> = [];

    for (const entry of request.entries) {
      try {
        if (Buffer.byteLength(entry.message_body, 'utf8') > this.config.max_message_size_bytes) {
          throw new Error('Message body exceeds max size');
        }

        // P4.2: enforce only when opt-in (see single-send path).
        if (
          this.schemaValidator &&
          this.schemaValidator.isEnforcing &&
          this.schemaValidator.isEnforcing(this.config.queue_name)
        ) {
          const result = this.schemaValidator.validate(this.config.queue_name, entry.message_body);
          if (!result.valid) {
            throw new Error(`SchemaValidationError: ${result.errors?.join(', ') ?? 'invalid'}`);
          }
        }

        if (this.config.fifo_queue && !entry.message_group_id) {
          throw new Error('message_group_id is required for FIFO queues');
        }

        const message_id = uuidv4();
        let dedup_id = entry.message_deduplication_id;

        if (this.config.fifo_queue) {
          if (!dedup_id && this.config.content_based_deduplication) {
            dedup_id = crypto.createHash('md5').update(entry.message_body).digest('hex');
          } else if (!dedup_id) {
            throw new Error('message_deduplication_id required when content_based_deduplication is false');
          }
          const dedupResult = this.dedupStore.putIfAbsent(dedup_id, message_id, 300000);
          if (!dedupResult.reserved) {
            throw new Error('DuplicateMessage');
          }
          reservations.push({ dedupId: dedup_id, messageId: message_id });
        }

        const md5_of_body = crypto.createHash('md5').update(entry.message_body).digest('hex');

        const internalMessage: InternalMessage = {
          message_id,
          body: entry.message_body,
          attributes: entry.message_attributes
            ? Object.fromEntries(
                Object.entries(entry.message_attributes).map(([k, v]) => [
                  k,
                  v.string_value ?? v.binary_value?.toString('base64') ?? '',
                ])
              )
            : {},
          system_attributes: {
            SentTimestamp: Date.now().toString(),
            SenderId: 'system',
            ...(entry.event_name ? { EventName: entry.event_name } : {}),
            ...(entry.schema_version !== undefined
              ? { SchemaVersion: String(entry.schema_version) }
              : {}),
          },
          md5_of_body,
          sent_timestamp: new Date().toISOString(),
          approximate_receive_count: 0,
          message_group_id: entry.message_group_id,
          message_deduplication_id: dedup_id,
        };

        if (this.config.fifo_queue) {
          internalMessage.sequence_number = (++this.sequenceCounter).toString();
        }

        const effectiveDelay = entry.delay_seconds ?? this.config.delay_seconds;
        const delayUntilMs = effectiveDelay > 0 ? Date.now() + effectiveDelay * 1000 : undefined;

        const envelope: Envelope<InternalMessage> = {
          id: message_id,
          body: internalMessage,
          attributes: internalMessage.attributes,
          enqueuedAtMs: Date.now(),
          attemptCount: 0,
          groupId: entry.message_group_id,
          dedupKey: dedup_id,
          delayUntilMs,
        };

        if (delayUntilMs && delayUntilMs > Date.now()) {
          delayed.push(envelope);
          successful.push({
            id: entry.id,
            message_id,
            md5_of_message_body: md5_of_body,
            sequence_number: internalMessage.sequence_number,
          });
        } else {
          immediateItems.push({ id: entry.id, envelope, md5: md5_of_body, seqNum: internalMessage.sequence_number });
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : 'Unknown error';
        let code = 'SendMessageFailed';
        if (message === 'Message body exceeds max size') code = 'MessageTooLarge';
        else if (message === 'DuplicateMessage') code = 'DuplicateMessage';
        else if (message.startsWith('SchemaValidationError')) code = 'SchemaValidationError';
        else if (message.includes('message_group_id') || message.includes('message_deduplication_id')) code = 'InvalidParameterValue';
        failed.push({ id: entry.id, sender_fault: true, code, message });
      }
    }

    // One durable write for the whole batch: either every entry is accepted
    // below or the call fails and the producer retries all of them.
    const envelopes = immediateItems.map((item) => item.envelope);
    if (delayed.length > 0) await this.persist([...delayed, ...envelopes]);

    if (immediateItems.length > 0) {
      const result = delayed.length > 0
        ? await this.enqueueAccepted(envelopes)
        : await this.batchedQueue.enqueueBatch(envelopes);
      this.releaseDedup(reservations.filter((r) => result.failed.some((f) => f.id === r.messageId)));
      reservations.length = 0;
      const failedIds = new Set(result.failed.map((f) => f.id));

      for (const item of immediateItems) {
        if (failedIds.has(item.envelope.id)) {
          const batchFail = result.failed.find((f) => f.id === item.envelope.id);
          failed.push({ id: item.id, sender_fault: false, code: 'EnqueueFailed', message: batchFail?.reason ?? 'Enqueue failed' });
        } else {
          successful.push({
            id: item.id,
            message_id: item.envelope.id,
            md5_of_message_body: item.md5,
            sequence_number: item.seqNum,
          });
          await this.fanOutToGroups(item.envelope);
        }
      }
      this.waitEmitter.emit('message-available');
    }
    for (const envelope of delayed) this.delayedStore.add(envelope);

    logger.debug(
      { queue: this.config.queue_name, successful: successful.length, failed: failed.length },
      'Batch send completed'
    );

    return { successful, failed };
  }

  /**
   * True when the queue still holds exactly this lease for its message.
   * Every receive leases under the same worker id, so the queue's own
   * worker check cannot tell two consumers apart; identity can, because
   * a new receive or an extension stores a new lease object.
   */
  private retireHandle(receiptHandle: string, durableUntilMs: number): void {
    this.retiredHandles.set(receiptHandle, durableUntilMs);
  }

  /** Refuse a handle this process retired whose durable record is still live. */
  private async refuseRetiredHandle(receiptHandle: string, owner: string | undefined): Promise<void> {
    const until = this.retiredHandles.get(receiptHandle);
    if (until === undefined) return;
    if (until <= Date.now()) {
      this.retiredHandles.delete(receiptHandle);
      return;
    }
    if (owner !== undefined) {
      try {
        await this.leaseStore.release(this.config.queue_name, receiptHandle, owner);
      } catch {
        // Still refused below; the record expires on its own.
      }
    }
    throw new Error('Receipt handle is no longer active for this message');
  }

  private leaseIsCurrent(lease: BatchLease<InternalMessage>): boolean {
    const bq = batchedQueueInternalState(this.batchedQueue);
    if (!bq?.inflight) return true;
    return bq.inflight.get(lease.envelope.id) === lease;
  }

  private recoverExpiredLeases(): void {
    const now = Date.now();
    for (const [handle, until] of this.retiredHandles) {
      if (until <= now) this.retiredHandles.delete(handle);
    }
    const bq = batchedQueueInternalState(this.batchedQueue);
    if (!bq) return;
    const inflight: Map<string, BatchLease<InternalMessage>> = bq.inflight as Map<string, BatchLease<InternalMessage>>;
    if (!inflight) return;

    const expiredMessageIds: string[] = [];
    const fifoExpired: Array<Envelope<InternalMessage>> = [];
    for (const [id, lease] of inflight) {
      if (lease.leaseExpiresAtMs <= now && !bq.isRemovalPending?.(id)) {
        inflight.delete(id);
        (lease.envelope as { attemptCount?: number }).attemptCount = (lease.envelope.attemptCount ?? 0) + 1;
        if (this.config.fifo_queue) fifoExpired.push(lease.envelope);
        else bq.pending!.push(lease.envelope);
        expiredMessageIds.push(id);
        // Clear FIFO group lock so the next receive can pick up messages from this group
        if (lease.envelope.groupId) {
          this.fifoLocks.release(lease.envelope.groupId);
        }
      }
    }

    // FIFO: back to the head, ahead of the younger messages of the same group.
    // A group has at most one message in flight, so lease order is enough.
    if (fifoExpired.length > 0) bq.pending = [...fifoExpired, ...bq.pending!];

    // Phase 2: also reap the durable lease records for any in-memory
    // leases that just expired. Fire-and-forget — failures are logged but
    // not surfaced; the DDB TTL sweep is the safety net.
    if (expiredMessageIds.length > 0) {
      this.reapDurableLeasesForMessages(expiredMessageIds).catch((err) => {
        logger.warn(
          { queue: this.config.queue_name, err },
          'Durable lease reap (in-memory expiry path) failed',
        );
      });
    }

    // Cross-process reaping is intentionally NOT done here. The per-second
    // sweep already removes entries from the in-memory receiptHandles map.
    // Eagerly calling reapExpired would wipe durable records before
    // deleteMessage/changeVisibility can distinguish "expired" from "unknown".
    // DDB-backed stores rely on item-level TTL for autonomous cleanup.
    // Single-node in-memory stores are scoped to process lifetime.
  }

  /**
   * For a list of envelope ids that just expired in-memory, find the
   * matching receipt handles and remove the durable lease records.
   */
  private async reapDurableLeasesForMessages(messageIds: string[]): Promise<void> {
    // Remove from the in-memory receipt map. We intentionally do NOT release
    // the durable lease record here: callers (deleteMessage, changeVisibility)
    // that arrive after expiry can still distinguish "expired" vs "unknown"
    // by querying the durable store and checking claimedUntilMs. The durable
    // records are cleaned up lazily by the leaseStore.reapExpired() cross-
    // process sweep (called every second below).
    for (const [handle, entry] of this.receiptHandles) {
      if (entry.expiresAtMs > Date.now()) continue;
      if (messageIds.includes(entry.lease.envelope.id)) {
        this.receiptHandles.delete(handle);
      }
    }
  }

  async receiveMessage(request: ReceiveMessageRequest): Promise<ReceiveMessageResponse> {
    return withSpan(
      'mq.queue.receive',
      {
        'mq.queue_name': this.config.queue_name,
        'mq.max_messages': request.max_number_of_messages ?? 1,
      },
      async (span) => {
        const result = await this.receiveMessageImpl(request);
        span.setAttribute('mq.received_count', result.messages.length);
        return result;
      },
    );
  }

  private async receiveMessageImpl(request: ReceiveMessageRequest): Promise<ReceiveMessageResponse> {
    if (this.isShuttingDown || this.isDraining) {
      throw new Error('Queue is shutting down');
    }

    const maxMessages = request.max_number_of_messages ?? 1;
    const visibilityTimeout =
      request.visibility_timeout ?? this.config.visibility_timeout_seconds;

    // Phase 4: consumer-group fan-out path.
    // When a consumerGroupId is provided, register the group (idempotent)
    // and serve from its shadow queue. Long-poll is NOT wired for the
    // group path in this scaffold (deferred — group queues need their own
    // waitEmitter or a shared one).
    if (request.consumer_group_id) {
      const groupId = request.consumer_group_id;
      // Ensure the shadow queue exists so future enqueues fan-out to it.
      this.ensureGroupQueue(groupId);
      const msgs = await this.tryReceiveBatchForGroup(groupId, maxMessages, visibilityTimeout);
      return { messages: msgs };
    }

    // Legacy (no consumer group) path — unchanged.

    // First attempt: do the normal lease cycle. If we get messages,
    // return immediately — matches `wait_time_seconds = 0` semantics
    // and is the hot-path for busy queues.
    const first = await this.tryReceiveBatch(maxMessages, visibilityTimeout);
    if (first.length > 0) {
      return { messages: first };
    }

    // Long-poll path: queue was empty. Park up to MAX_WAIT_TIME_SECONDS
    // (clamped) waiting for `sendMessage` or the delayed-sweeper to
    // signal that a message is available, then retry the lease once.
    const requestedWait = request.wait_time_seconds ?? 0;
    if (requestedWait <= 0) {
      return { messages: [] };
    }
    const clampedWait = Math.min(requestedWait, MAX_WAIT_TIME_SECONDS);
    const signal = isAbortSignal(request.abort_signal) ? request.abort_signal : undefined;
    await this.waitForMessage(clampedWait * 1000, signal);

    if (signal?.aborted) {
      // The caller is gone: leasing now would hide the message from live
      // consumers for a whole visibility timeout.
      return { messages: [] };
    }

    if (this.isShuttingDown || this.isDraining) {
      // Don't lease against a shutting-down queue — the test/teardown
      // path expects shutdown to drain cleanly.
      return { messages: [] };
    }

    const second = await this.tryReceiveBatch(maxMessages, visibilityTimeout);
    return { messages: second };
  }

  /**
   * Park the caller for up to `timeoutMs` ms, returning early if a
   * 'message-available' event fires. Always resolves — never throws —
   * because callers will simply retry the lease and tolerate an empty
   * response. The listener is registered with `once()` so we don't have
   * to clean it up on the happy path; on timeout we explicitly remove it
   * to avoid a slow leak when many polls expire empty.
   */
  private waitForMessage(timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return new Promise<void>((resolve) => {
      if (signal?.aborted) {
        resolve();
        return;
      }
      let settled = false;
      const finish = () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        this.waitEmitter.off('message-available', finish);
        signal?.removeEventListener('abort', finish);
        resolve();
      };
      const timer = setTimeout(finish, timeoutMs);
      // Don't keep the event loop alive solely on this timer — long
      // polls should never block process exit.
      if (typeof timer.unref === 'function') timer.unref();
      this.waitEmitter.once('message-available', finish);
      // A caller that disconnected stops waiting now instead of holding a
      // wake-up (and then a lease) for up to the full wait time.
      signal?.addEventListener('abort', finish, { once: true });
    });
  }

  // ---------------------------------------------------------------------------
  // Phase 4 helpers — consumer-group fan-out
  // ---------------------------------------------------------------------------

  /**
   * Register a consumer group, creating its shadow queue if necessary.
   * Idempotent: calling with an already-registered groupId is a no-op.
   * Returns the group's BatchedQueue.
   */
  private ensureGroupQueue(groupId: string): BatchedQueue<InternalMessage> {
    let gq = this.groupQueues.get(groupId);
    if (!gq) {
      gq = new InMemoryBatchedQueue<InternalMessage>();
      this.groupQueues.set(groupId, gq);
      this.groupReceiptHandles.set(groupId, new Map());
      logger.debug(
        { queue: this.config.queue_name, groupId },
        'Consumer group shadow queue created',
      );
    }
    return gq;
  }

  /**
   * Explicitly register a consumer group so subsequent sends fan-out to it
   * immediately. Idempotent — calling with an already-registered groupId is
   * a no-op. Called by QueueService.joinConsumerGroup() (wave20-b).
   */
  registerConsumerGroup(groupId: string): void {
    this.ensureGroupQueue(groupId);
  }

  /**
   * Unregister a consumer group and discard its shadow queue. Subsequent
   * sends will no longer fan-out to this group. Called by
   * QueueService.leaveConsumerGroup() when the last member leaves (wave20-b).
   */
  unregisterConsumerGroup(groupId: string): void {
    this.groupQueues.delete(groupId);
    this.groupReceiptHandles.delete(groupId);
    // Clean up the reverse-lookup entries that belonged to this group.
    for (const [handle, gid] of this.receiptHandleToGroup) {
      if (gid === groupId) {
        this.receiptHandleToGroup.delete(handle);
      }
    }
    logger.debug(
      { queue: this.config.queue_name, groupId },
      'Consumer group shadow queue removed',
    );
  }

  /**
   * Fan a newly-enqueued envelope out to every registered group shadow queue.
   * Called by sendMessage after the main-queue enqueue succeeds.
   * Fire-and-forget failures are logged; a dropped fan-out means that group
   * misses the message (acceptable for scaffold — see deferred items at top).
   */
  private async fanOutToGroups(envelope: Envelope<InternalMessage>): Promise<void> {
    if (this.groupQueues.size === 0) return;
    const copy = { ...envelope, attemptCount: 0 };
    for (const [groupId, gq] of this.groupQueues) {
      try {
        const result = await gq.enqueueBatch([copy]);
        if (result.failed.length > 0) {
          logger.warn(
            { queue: this.config.queue_name, groupId, reason: result.failed[0].reason },
            'Consumer-group fan-out enqueue failed',
          );
        }
      } catch (err) {
        logger.warn(
          { queue: this.config.queue_name, groupId, err },
          'Consumer-group fan-out threw (non-fatal)',
        );
      }
    }
  }

  /**
   * Lease-and-format one batch from a group shadow queue. Mirrors
   * tryReceiveBatch but operates on the group's dedicated BatchedQueue and
   * receipt-handle map. DLQ routing is intentionally omitted (deferred —
   * see Phase 4 deferred items at top of file).
   */
  private async tryReceiveBatchForGroup(
    groupId: string,
    maxMessages: number,
    visibilityTimeout: number,
  ): Promise<Message[]> {
    const gq = this.ensureGroupQueue(groupId);
    const handles = this.groupReceiptHandles.get(groupId)!;
    const messages: Message[] = [];

    const leases = await gq.leaseBatch('worker', {
      maxMessages,
      durationMs: visibilityTimeout * 1000,
      nowMs: Date.now(),
    });

    for (const lease of leases) {
      const internalMessage = lease.envelope.body;
      const approximate_receive_count = (lease.attemptCount ?? 0) + 1;

      if (!internalMessage.first_receive_timestamp) {
        internalMessage.first_receive_timestamp = new Date().toISOString();
      }

      // Decompress if needed
      let bodyToReturn = internalMessage.body;
      if (internalMessage.system_attributes.Compressed === 'true') {
        try {
          const compressed_buffer = Buffer.from(internalMessage.body, 'base64');
          const decompressed_buffer = await gunzipAsync(compressed_buffer);
          bodyToReturn = decompressed_buffer.toString('utf8');
        } catch (err) {
          logger.error(
            {
              queueName: this.config.queue_name,
              messageId: internalMessage.message_id,
              consumerGroup: groupId,
              error: err,
            },
            'Failed to decompress message (group path)',
          );
          throw new Error('Failed to decompress message');
        }
      }

      const receipt_handle = `grp:${groupId}:${uuidv4()}`;
      const nowMs = Date.now();
      const expiresAtMs = nowMs + visibilityTimeout * 1000;
      handles.set(receipt_handle, { lease, expiresAtMs, receivedAtMs: nowMs });
      // Register the reverse lookup so deleteMessage can route to this group.
      this.receiptHandleToGroup.set(receipt_handle, groupId);

      messages.push({
        ...internalMessage,
        body: bodyToReturn,
        approximate_receive_count,
        receipt_handle,
      });

      logger.debug(
        { message_id: internalMessage.message_id, queue: this.config.queue_name, groupId },
        'Message received (consumer-group path)',
      );
    }

    return messages;
  }

  // ---------------------------------------------------------------------------
  // End Phase 4 helpers
  // ---------------------------------------------------------------------------

  /**
   * Lease-and-format one batch. Extracted so `receiveMessage` can call
   * it twice: once for the immediate (wait=0) path and once after a
   * long-poll wake-up. All FIFO group locking, DLQ routing, receipt
   * handle minting and durable-lease persistence live here.
   */
  private async tryReceiveBatch(
    maxMessages: number,
    visibilityTimeout: number,
  ): Promise<Message[]> {
    const messages: Message[] = [];

    // Recover expired leases (visibility timeout expiry)
    this.recoverExpiredLeases();

    // Enforce max_inflight_messages: cap how many new leases we can hand out
    const maxInflight = this.config.max_inflight_messages;
    if (maxInflight != null && maxInflight > 0) {
      const currentInflight = this.receiptHandles.size;
      if (currentInflight >= maxInflight) {
        return [];
      }
      maxMessages = Math.min(maxMessages, maxInflight - currentInflight);
    }

    // FIFO queues: only one message per group at a time
    const processedGroups = new Set<string>();

    // For FIFO queues, scan one at a time to find messages from different groups
    // while preserving queue order. For standard queues, lease the batch at once.
    let leases: Array<BatchLease<InternalMessage>>;
    if (this.config.fifo_queue) {
      // Mutex serializes concurrent receivers so nack-unshifts don't
      // interleave and corrupt per-group ordering.
      leases = await this.fifoLocks.withReceiveMutex(async () => {
        const acquired: Array<BatchLease<InternalMessage>> = [];
        const bq = batchedQueueInternalState(this.batchedQueue);
        const pendingCount = bq?.pendingCount?.() ?? bq?.pending?.length ?? 0;
        const skipped: Array<BatchLease<InternalMessage>> = [];

        // Snapshot locked groups before the scan. A concurrent deleteMessage
        // (or lease-expiry recovery) can free a group lock mid-scan; without
        // a snapshot we would treat the just-unlocked group as available and
        // could lease a later message from it while its earlier message is
        // still finishing delete, violating per-group send order.
        const lockedAtStart = this.fifoLocks.snapshotLocked();

        for (let i = 0; i < pendingCount && acquired.length < maxMessages; i++) {
          const batch = await this.batchedQueue.leaseBatch('worker', {
            maxMessages: 1,
            durationMs: visibilityTimeout * 1000,
            nowMs: Date.now(),
          });
          if (batch.length === 0) break;
          const lease = batch[0];
          const msg = lease.envelope.body;
          const gid = msg.message_group_id;

          if (gid && (lockedAtStart.has(gid) || processedGroups.has(gid))) {
            skipped.push(lease);
            continue;
          }

          if (gid) {
            this.fifoLocks.acquire(gid);
            processedGroups.add(gid);
          }
          acquired.push(lease);
        }

        // Return skipped messages to the queue in reverse order to preserve ordering
        for (let i = skipped.length - 1; i >= 0; i--) {
          await this.batchedQueue.nackBatch([skipped[i]], { retry: true });
        }
        return acquired;
      });
    } else {
      leases = [...await this.batchedQueue.leaseBatch('worker', {
        maxMessages,
        durationMs: visibilityTimeout * 1000,
        nowMs: Date.now(),
      })];
    }

    for (const lease of leases) {
      const internalMessage = lease.envelope.body;
      const attemptCount = lease.attemptCount;

      // Update receive count and timestamp
      const approximate_receive_count = attemptCount + 1;
      if (!internalMessage.first_receive_timestamp) {
        internalMessage.first_receive_timestamp = new Date().toISOString();
        internalMessage.system_attributes.ApproximateFirstReceiveTimestamp =
          Date.now().toString();
      }
      internalMessage.system_attributes.ApproximateReceiveCount =
        approximate_receive_count.toString();

      // Check DLQ routing
      if (
        this.config.redrive_policy &&
        approximate_receive_count > this.config.redrive_policy.max_receive_count
      ) {
        await withSpan(
          'mq.dlq.route',
          {
            'mq.source_queue': this.config.queue_name,
            'mq.dlq_queue':
              this.config.redrive_policy?.dead_letter_target_arn ?? 'unknown',
            'mq.message_id': internalMessage.message_id,
            'mq.attempts': approximate_receive_count,
          },
          async () => {
            logger.info(
              { message_id: internalMessage.message_id, queue: this.config.queue_name },
              'Message moved to DLQ (max receive count exceeded)'
            );

            // Stamp DLQ provenance metadata before routing
            internalMessage.system_attributes.SourceQueue = this.config.queue_name;
            internalMessage.system_attributes.OriginalSentTimestamp =
              internalMessage.sent_timestamp ?? new Date().toISOString();
            internalMessage.system_attributes.OriginalMessageId = internalMessage.message_id;

            // Move to DLQ
            if (this.dlqCallback) {
              await this.dlqCallback(lease.envelope);
            }
            if (this.deadLetterQueue) {
              await this.deadLetterQueue.put(lease.envelope, {
                lastError: 'Max receive count exceeded',
                failedAtMs: Date.now(),
                totalAttempts: approximate_receive_count,
              });
            }
            this.metrics.incrementDlqRouted(
              this.config.queue_name,
              'max_receive_count_exceeded',
            );

            // Complete (remove from main queue)
            assertBatchCompletion(await this.batchedQueue.completeBatch([lease]));
          },
        );
        continue;
      }

      // Decompress message body if needed
      let bodyToReturn = internalMessage.body;
      if (internalMessage.system_attributes.Compressed === 'true') {
        try {
          const compressed_buffer = Buffer.from(internalMessage.body, 'base64');
          const decompressed_buffer = await gunzipAsync(compressed_buffer);
          bodyToReturn = decompressed_buffer.toString('utf8');
        } catch (err) {
          logger.error(
            {
              queueName: this.config.queue_name,
              messageId: internalMessage.message_id,
              error: err,
            },
            'Failed to decompress message'
          );
          throw new Error('Failed to decompress message');
        }
      }

      // Generate receipt handle with expiry tracking
      const receipt_handle = uuidv4();
      const nowMs = Date.now();
      const expiresAtMs = nowMs + visibilityTimeout * 1000;
      this.receiptHandles.set(receipt_handle, { lease, expiresAtMs, receivedAtMs: nowMs });

      // Phase 2: persist the lease record. Failures are logged but do
      // not block delivery — durability is best-effort here; the
      // at-least-once contract still holds because the body is in the
      // durable MessageStore. A dropped durable lease just means a
      // crash-restart will redeliver the message.
      const record: LeaseRecord = {
        receiptHandle: receipt_handle,
        messageId: internalMessage.message_id,
        claimedBy: lease.workerId,
        claimedUntilMs: expiresAtMs,
        leasedAtMs: Date.now(),
        attemptCount: approximate_receive_count,
      };
      try {
        await this.leaseStore.tryClaim(this.config.queue_name, record);
      } catch (err) {
        logger.warn(
          { receipt_handle, message_id: internalMessage.message_id, err },
          'Durable lease tryClaim failed (non-fatal)',
        );
      }

      messages.push({
        ...internalMessage,
        body: bodyToReturn,
        approximate_receive_count,
        receipt_handle,
      });

      logger.debug(
        { message_id: internalMessage.message_id, queue: this.config.queue_name },
        'Message received'
      );
    }

    return messages;
  }

  async deleteMessage(request: DeleteMessageRequest): Promise<DeleteMessageResponse> {
    return withSpan(
      'mq.queue.delete_message',
      {
        'mq.queue_name': this.config.queue_name,
      },
      async (span) => {
        return this.deleteMessageImpl(request, span);
      },
    );
  }

  private async deleteMessageImpl(
    request: DeleteMessageRequest,
    span: Span,
  ): Promise<DeleteMessageResponse> {
    if (this.isShuttingDown) {
      throw new Error('Queue is shutting down');
    }

    const { receipt_handle } = request;

    // wave20-b: consumer-group receipt handles are prefixed `grp:<groupId>:`
    // and tracked in the per-group receipt handle map. Route them to their
    // group's shadow queue so that group-A deleting a message doesn't affect
    // group-B's copy.
    const groupId = this.receiptHandleToGroup.get(receipt_handle);
    if (groupId !== undefined) {
      return this.deleteMessageForGroup(receipt_handle, groupId);
    }

    const entry = this.receiptHandles.get(receipt_handle);
    if (!entry) {
      // Phase 2 cross-process path: maybe this handle was claimed on
      // another replica. Check the durable LeaseStore before giving up.
      const durable = await this.leaseStore.get(this.config.queue_name, receipt_handle);
      if (!durable) {
        throw new Error('Invalid receipt handle');
      }
      if (durable.claimedUntilMs <= Date.now()) {
        await this.leaseStore.release(this.config.queue_name, receipt_handle, durable.claimedBy);
        throw new Error('Receipt handle has expired');
      }
      // A handle this process already rotated out or handed back is not a
      // recovered receipt, even when its durable release failed.
      await this.refuseRetiredHandle(receipt_handle, durable.claimedBy);
      // Recovered receipts must delete the body as well as the lease. Refuse
      // if it has already been leased again; that newer consumer owns it.
      if (!(this.batchedQueue instanceof DurableBackedBatchedQueue)
          || !await this.batchedQueue.removePending(durable.messageId)) {
        throw new Error('Receipt handle is no longer active for this message');
      }
      await this.leaseStore.release(this.config.queue_name, receipt_handle, durable.claimedBy);
      span.setAttribute('mq.message_id', durable.messageId);
      return { success: true };
    }

    // Check if handle has expired
    if (Date.now() > entry.expiresAtMs) {
      this.receiptHandles.delete(receipt_handle);
      // Best-effort durable cleanup.
      try {
        await this.leaseStore.release(this.config.queue_name, receipt_handle, entry.lease.workerId);
      } catch (err) {
        logger.warn(
          { receipt_handle, message_id: entry.lease.envelope.body.message_id, queue: this.config.queue_name },
          'Failed to release durable lease during expired receipt-handle cleanup',
        );
      }
      throw new Error('Receipt handle has expired');
    }

    const lease = entry.lease;
    const internalMessage = lease.envelope.body;
    span.setAttribute('mq.message_id', internalMessage.message_id);

    // A handle whose lease was swept and handed to another consumer must not
    // delete that consumer's message (REC-15).
    if (!this.leaseIsCurrent(lease)) {
      this.receiptHandles.delete(receipt_handle);
      throw new Error('Receipt handle is no longer active for this message');
    }

    // Complete the lease (removes from queue)
    assertBatchCompletion(await this.batchedQueue.completeBatch([lease]));
    const receivedAtMs = entry.receivedAtMs;
    this.receiptHandles.delete(receipt_handle);
    if (receivedAtMs !== undefined) {
      this.metrics.observeMessageProcessingDuration(Date.now() - receivedAtMs);
    }

    // Release FIFO group lock AFTER the inflight removal. Releasing earlier
    // leaves a window where the lock is gone but the message is still
    // in flight — a concurrent receive scan sees the group as free and can
    // lease a later message from it out of per-group order.
    if (this.config.fifo_queue && internalMessage.message_group_id) {
      this.fifoLocks.release(internalMessage.message_group_id);
    }

    // Phase 2: release durable lease. Non-fatal on failure — TTL is the
    // safety net.
    try {
      await this.leaseStore.release(this.config.queue_name, receipt_handle, lease.workerId);
    } catch (err) {
      logger.warn(
        { receipt_handle, err },
        'Durable lease release failed (delete path); TTL will reap',
      );
    }

    logger.debug(
      { message_id: internalMessage.message_id, queue: this.config.queue_name },
      'Message deleted'
    );

    return { success: true };
  }

  /**
   * wave20-b: Complete the lease for a group receipt handle in the group's
   * dedicated shadow queue. Group deletes are isolated: completing a lease in
   * group-A's queue has no effect on group-B's copy of the same message.
   */
  private async deleteMessageForGroup(
    receipt_handle: string,
    groupId: string,
  ): Promise<DeleteMessageResponse> {
    const handles = this.groupReceiptHandles.get(groupId);
    const entry = handles?.get(receipt_handle);
    if (!entry) {
      throw new Error('Invalid receipt handle');
    }
    if (Date.now() > entry.expiresAtMs) {
      handles!.delete(receipt_handle);
      this.receiptHandleToGroup.delete(receipt_handle);
      throw new Error('Receipt handle has expired');
    }

    const gq = this.groupQueues.get(groupId);
    if (gq) {
      assertBatchCompletion(await gq.completeBatch([entry.lease]));
    }
    const receivedAtMs = entry.receivedAtMs;
    handles!.delete(receipt_handle);
    this.receiptHandleToGroup.delete(receipt_handle);
    if (receivedAtMs !== undefined) {
      this.metrics.observeMessageProcessingDuration(Date.now() - receivedAtMs);
    }

    logger.debug(
      {
        message_id: entry.lease.envelope.body.message_id,
        queue: this.config.queue_name,
        groupId,
      },
      'Message deleted (consumer-group path)',
    );

    return { success: true };
  }

  async changeMessageVisibility(
    request: ChangeMessageVisibilityRequest
  ): Promise<ChangeMessageVisibilityResponse> {
    if (this.isShuttingDown) {
      throw new Error('Queue is shutting down');
    }

    const { receipt_handle, visibility_timeout } = request;

    const entry = this.receiptHandles.get(receipt_handle);
    if (!entry) {
      // Not in-process — check durable store for expired-vs-unknown distinction.
      const durable = await this.leaseStore.get(this.config.queue_name, receipt_handle);
      if (!durable) {
        throw new Error('Invalid receipt handle');
      }
      if (durable.claimedUntilMs <= Date.now()) {
        throw new Error('Receipt handle has expired');
      }
      await this.refuseRetiredHandle(receipt_handle, durable.claimedBy);
      // Live durable lease but not in this process (cross-replica). Cannot
      // safely re-lease from here; treat as invalid for this node.
      throw new Error('Invalid receipt handle');
    }

    // Check if handle has expired
    if (Date.now() > entry.expiresAtMs) {
      this.receiptHandles.delete(receipt_handle);
      throw new Error('Receipt handle has expired');
    }

    const lease = entry.lease;

    // The handle must still name the lease the queue holds for this message.
    // If the message was swept back and leased to another consumer, this
    // handle no longer owns it (REC-15).
    if (!this.leaseIsCurrent(lease)) {
      this.receiptHandles.delete(receipt_handle);
      throw new Error('Receipt handle is no longer active for this message');
    }

    // visibility_timeout 0: hand the message back to the queue at once.
    if (visibility_timeout === 0) {
      assertBatchCompletion(await this.batchedQueue.nackBatch([lease], { retry: true }));
      this.receiptHandles.delete(receipt_handle);
      this.retireHandle(receipt_handle, entry.expiresAtMs);
      const groupId = lease.envelope.body.message_group_id;
      if (this.config.fifo_queue && groupId) {
        this.fifoLocks.release(groupId);
      }
      try {
        await this.leaseStore.release(this.config.queue_name, receipt_handle, lease.workerId);
      } catch (err) {
        logger.warn(
          { receipt_handle, message_id: lease.envelope.body.message_id, queue: this.config.queue_name },
          'Failed to release durable lease after visibility timeout 0',
        );
      }
      this.waitEmitter.emit('message-available');
      logger.debug(
        { message_id: lease.envelope.body.message_id, queue: this.config.queue_name },
        'Visibility timeout changed to 0; message released',
      );
      return { success: true };
    }

    // Extend this message's own lease in place. The old implementation
    // nacked the message and re-leased whatever was at the front of the
    // queue, so with two consumers a heartbeat could end up holding, and
    // later deleting, another consumer's job (REC-15). The message never
    // leaves the in-flight set here, so no other receive can take it.
    const nowMs = Date.now();
    const expiresAtMs = nowMs + visibility_timeout * 1000;
    const extended: BatchLease<InternalMessage> = { ...lease, leaseExpiresAtMs: expiresAtMs };
    const bq = batchedQueueInternalState(this.batchedQueue);
    if (!bq?.inflight) {
      throw new Error('Visibility change is not supported by this queue backend');
    }
    (bq.inflight as Map<string, BatchLease<InternalMessage>>).set(lease.envelope.id, extended);

    // Rotate the receipt handle: the old one stops working, the new one
    // names the same message.
    this.receiptHandles.delete(receipt_handle);
    this.retireHandle(receipt_handle, entry.expiresAtMs);
    const newReceiptHandle: string = uuidv4();
    this.receiptHandles.set(newReceiptHandle, {
      lease: extended,
      expiresAtMs,
      receivedAtMs: entry.receivedAtMs ?? nowMs,
    });

    try {
      await this.leaseStore.release(this.config.queue_name, receipt_handle, lease.workerId);
    } catch (err) {
      logger.warn(
        { receipt_handle, message_id: lease.envelope.body.message_id, queue: this.config.queue_name },
        'Failed to release durable lease during visibility timeout extension',
      );
    }
    const record: LeaseRecord = {
      receiptHandle: newReceiptHandle,
      messageId: lease.envelope.body.message_id,
      claimedBy: lease.workerId,
      claimedUntilMs: expiresAtMs,
      leasedAtMs: nowMs,
      attemptCount: lease.attemptCount,
    };
    try {
      await this.leaseStore.tryClaim(this.config.queue_name, record);
    } catch (err) {
      logger.warn(
        { receipt_handle: newReceiptHandle, err },
        'Durable lease tryClaim failed on visibility extension',
      );
    }

    logger.debug(
      { message_id: lease.envelope.body.message_id, queue: this.config.queue_name },
      'Visibility timeout changed'
    );

    return { success: true, new_receipt_handle: newReceiptHandle };
  }

  async getQueueAttributes(
    _request: GetQueueAttributesRequest
  ): Promise<GetQueueAttributesResponse> {
    const bq = batchedQueueInternalState(this.batchedQueue);
    const pendingCount = bq?.pendingCount?.() ?? 0;
    const inflightCount = bq?.inflightCount?.() ?? 0;
    const maxInflight = this.config.max_inflight_messages ?? 0;
    const saturationPct = maxInflight > 0
      ? ((inflightCount / maxInflight) * 100).toFixed(2)
      : '0.00';
    const dlqDepth = this.deadLetterQueue ? await this.deadLetterQueue.size() : 0;

    return {
      attributes: {
        QueueArn: `arn:message-queue:queue:${this.config.queue_name}`,
        ApproximateNumberOfMessages: pendingCount.toString(),
        ApproximateNumberOfMessagesNotVisible: inflightCount.toString(),
        ApproximateNumberOfMessagesDelayed: this.delayedStore.size().toString(),
        ApproximateNumberOfMessagesInDLQ: dlqDepth.toString(),
        VisibilityTimeout: this.config.visibility_timeout_seconds.toString(),
        FifoQueue: this.config.fifo_queue.toString(),
        MessageRetentionPeriod: this.config.message_retention_period_seconds.toString(),
        MaximumMessageSize: this.config.max_message_size_bytes.toString(),
        MaxInflightMessages: maxInflight.toString(),
        InflightSaturationPercent: saturationPct,
      },
    };
  }

  approximateMessageCount(): number {
    return batchedQueueInternalState(this.batchedQueue)?.pendingCount?.() ?? 0;
  }

  /**
   * P5 Phase 1: total message count including in-flight (leased) messages.
   * Used by the max_depth quota gate to determine whether the queue is at
   * capacity before accepting a new send.
   */
  totalMessageCount(): number {
    const bq = batchedQueueInternalState(this.batchedQueue);
    const pending = bq?.pendingCount?.() ?? 0;
    const inflight = bq?.inflightCount?.() ?? 0;
    return pending + inflight;
  }

  /**
   * Replay messages from the append-only log back into the queue (or a
   * target queue provided by the caller). Supports replay by sequential
   * offset or by sent timestamp. Returns the count of messages re-enqueued.
   */
  async replayMessages(opts: {
    fromOffset?: number;
    fromTimestamp?: string;
    targetQueue?: QueueInstance;
  }): Promise<number> {
    const { fromOffset, fromTimestamp, targetQueue } = opts;
    const dest = targetQueue ?? this;

    let entries = this.messageLog;

    if (fromOffset !== undefined) {
      entries = entries.filter((e) => e.offset >= fromOffset);
    } else if (fromTimestamp !== undefined) {
      const boundary = new Date(fromTimestamp).getTime();
      entries = entries.filter((e) => e.enqueuedAtMs >= boundary);
    } else {
      return 0;
    }

    for (const { message } of entries) {
      const envelope: Envelope<InternalMessage> = {
        id: uuidv4(),
        body: { ...message, approximate_receive_count: 0 },
        attributes: message.attributes,
        enqueuedAtMs: Date.now(),
        attemptCount: 0,
        groupId: message.message_group_id,
      };
      const result = await dest.batchedQueue.enqueueBatch([envelope]);
      if (result.failed.length === 0) {
        await dest.fanOutToGroups(envelope);
        dest.waitEmitter.emit('message-available');
      }
    }

    return entries.length;
  }

  async purgeQueue(_request: PurgeQueueRequest): Promise<PurgeQueueResponse> {
    if (this.isShuttingDown) {
      throw new Error('Queue is shutting down');
    }

    const now = Date.now();
    if (now - this.lastPurgeTimestamp < 60000) {
      throw new Error('Purge in progress');
    }
    // Reserve the rate-limit slot before the first await so concurrent
    // purge calls in the same process observe it and bail out.
    this.lastPurgeTimestamp = now;

    // InMemoryBatchedQueue doesn't expose a purge method
    // We need to drain all messages by leasing and completing them
    const bq = batchedQueueInternalState(this.batchedQueue);
    const pendingCount = bq?.pendingCount?.() ?? 0;

    for (let i = 0; i < pendingCount; i += 100) {
      const leases = await this.batchedQueue.leaseBatch('purge', {
        maxMessages: 100,
        durationMs: 1000,
        nowMs: Date.now(),
      });
      if (leases.length > 0) {
        assertBatchCompletion(await this.batchedQueue.completeBatch(leases));
      }
      if (leases.length < 100) break;
    }

    this.receiptHandles.clear();
    this.retiredHandles.clear();

    // Phase 2: also clear durable leases for this queue.
    try {
      await this.leaseStore.clearQueue(this.config.queue_name);
    } catch (err) {
      logger.warn(
        { queue: this.config.queue_name, err },
        'Durable lease purge clearQueue failed (non-fatal)',
      );
    }

    logger.info({ queue: this.config.queue_name }, 'Queue purged');

    return { success: true };
  }

  getDelayedQueueDepth(): number {
    return this.delayedStore.size();
  }

  deleteExpiredMessages(retentionMs: number): number {
    const cutoff = Date.now() - retentionMs;
    const bq = batchedQueueInternalState(this.batchedQueue);
    if (!bq) return 0;
    const pending = bq.pending;
    if (!Array.isArray(pending)) return 0;
    const before = pending.length;
    bq.pending = pending.filter((env) => (env.enqueuedAtMs ?? 0) >= cutoff);
    return before - bq.pending.length;
  }

  beginDrain(): void {
    this.isDraining = true;
    this.waitEmitter.emit('message-available');
  }

  async shutdown(): Promise<void> {
    this.isShuttingDown = true;
    this.beginDrain();

    // Stop the delayed sweeper
    await this.delayedSweeper.stop();

    // Stop lease expiry sweep
    void this.leaseSweep.stop();

    // Wake any long-poll waiters so they observe `isShuttingDown` and
    // resolve with an empty response instead of hanging until their
    // timer fires.
    this.waitEmitter.emit('message-available');
    this.waitEmitter.removeAllListeners();
  }

  getDLQ(): DeadLetterQueue<InternalMessage> | undefined {
    return this.deadLetterQueue;
  }

  async getDLQDepth(): Promise<number> {
    if (!this.deadLetterQueue) return 0;
    return this.deadLetterQueue.size();
  }

  async inspectDLQ(maxMessages: number): Promise<Message[]> {
    if (!this.deadLetterQueue) return [];
    const page = await this.deadLetterQueue.list({ limit: maxMessages });
    return page.items.map((entry) => {
      const internal = entry.envelope.body;
      return {
        ...internal,
        body: internal.body,
        approximate_receive_count: entry.totalAttempts,
        receipt_handle: entry.envelope.id,
      };
    });
  }

  async redriveMessage(messageId: string): Promise<boolean> {
    if (!this.deadLetterQueue) return false;
    const result = await this.deadLetterQueue.redrive([messageId]);
    return result.redriven > 0;
  }

  async purgeDLQ(): Promise<number> {
    if (!this.deadLetterQueue) return 0;
    const result = await this.deadLetterQueue.purgeAll();
    return result.purged;
  }

  /**
   * Audit and clear orphaned FIFO group locks — locks for groups that have
   * no in-flight messages. Normally the background sweep handles this, but
   * operators can call this manually to unblock stuck groups.
   */
  auditFifoGroupLocks(): number {
    const bq = batchedQueueInternalState(this.batchedQueue);
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    return this.fifoLocks.audit(bq?.inflight as any);
  }

  setDlqCallback(cb: (envelope: Envelope<InternalMessage>) => Promise<void>): void {
    this.dlqCallback = cb;
  }

  async enqueueRaw(envelope: Envelope<InternalMessage>): Promise<void> {
    const copy = { ...envelope, attemptCount: 0 };
    await this.batchedQueue.enqueueBatch([copy]);
  }
}

/** A real AbortSignal — a request forwarded from a peer carries none (or `{}` after JSON). */
function isAbortSignal(value: unknown): value is AbortSignal {
  return typeof (value as AbortSignal | undefined)?.addEventListener === 'function'
    && typeof (value as AbortSignal).aborted === 'boolean';
}

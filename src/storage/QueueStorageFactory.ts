// QueueStorageFactory — choose the storage adapters (MQ-Phase 1/2/3/6).
//
// Selection precedence:
//   1. Explicit `kind` argument (tests).
//   2. `MESSAGE_QUEUE_STORE` env var ("memory" | "ddb").
//   3. Default: "memory" (backwards-compat for existing tests +
//      anyone running message-queue today).
//
// Returns a singleton-per-process by default to avoid opening multiple
// DDB clients. Tests can pass `forceNew: true` for isolation.

import logger from '../logger.js';
import {
  DdbConsumerOffsetStore,
  type DdbConsumerOffsetStoreOptions,
} from './DdbConsumerOffsetStore.js';
import { DdbDlqStore, type DdbDlqStoreOptions } from './DdbDlqStore.js';
import { DdbLeaseStore, type DdbLeaseStoreOptions } from './DdbLeaseStore.js';
import { DdbMessageStore, type DdbMessageStoreOptions } from './DdbMessageStore.js';
import {
  DdbQueueMetadataStore,
  type DdbQueueMetadataStoreOptions,
} from './DdbQueueMetadataStore.js';
import { InMemoryConsumerOffsetStore } from './InMemoryConsumerOffsetStore.js';
import { InMemoryDlqStore } from './InMemoryDlqStore.js';
import { InMemoryLeaseStore } from './InMemoryLeaseStore.js';
import { InMemoryMessageStore } from './InMemoryMessageStore.js';
import { InMemoryQueueMetadataStore } from './InMemoryQueueMetadataStore.js';
import type { ConsumerOffsetStore } from './ConsumerOffsetStore.js';
import type { DlqStore } from './DlqStore.js';
import type { LeaseStore } from './LeaseStore.js';
import type { MessageStore } from './MessageStore.js';
import type { QueueMetadataStore } from './QueueMetadataStore.js';

import { resolveMessageStoreKind, type MessageStoreKind } from './kind.js';
export { resolveMessageStoreKind, type MessageStoreKind } from './kind.js';

export interface CreateMessageStoreOptions {
  kind?: MessageStoreKind;
  ddb?: DdbMessageStoreOptions;
  forceNew?: boolean;
}

export interface CreateLeaseStoreOptions {
  kind?: MessageStoreKind;
  ddb?: DdbLeaseStoreOptions;
  forceNew?: boolean;
}

export interface CreateDlqStoreOptions {
  kind?: MessageStoreKind;
  ddb?: DdbDlqStoreOptions;
  forceNew?: boolean;
}

export interface CreateQueueMetadataStoreOptions {
  kind?: MessageStoreKind;
  ddb?: DdbQueueMetadataStoreOptions;
  forceNew?: boolean;
}

export interface CreateConsumerOffsetStoreOptions {
  kind?: MessageStoreKind;
  ddb?: DdbConsumerOffsetStoreOptions;
  forceNew?: boolean;
}

let cached: MessageStore | null = null;
let cachedLease: LeaseStore | null = null;
let cachedDlq: DlqStore | null = null;
let cachedQueueMetadata: QueueMetadataStore | null = null;
let cachedConsumerOffsets: ConsumerOffsetStore | null = null;

async function initializeStore(store: { init(): Promise<void>; shutdown(): Promise<void> }): Promise<void> {
  try { await store.init(); }
  catch (error) {
    try { await store.shutdown(); } catch { /* Preserve the initialization error. */ }
    throw error;
  }
}

export async function createMessageStore(
  opts: CreateMessageStoreOptions = {},
): Promise<MessageStore> {

  const kind = resolveMessageStoreKind(opts.kind);
  if (kind === 'ddb-v2') throw new Error('ddb-v2 requires the transactional delivery store; legacy adapters cannot be mixed');
  if (cached && !opts.forceNew) return cached;
  let store: MessageStore;
  if (kind === 'ddb') {
    store = new DdbMessageStore(opts.ddb);
  } else {
    store = new InMemoryMessageStore();
  }
  await initializeStore(store);
  logger.info({ kind }, 'MessageStore initialized');
  if (!opts.forceNew) cached = store;
  return store;
}

/**
 * MQ-Phase 2 — durable lease store. Activated by the same
 * MESSAGE_QUEUE_STORE env var as the MessageStore so the two adapters
 * wire together: switching to "ddb" makes both bodies + leases durable.
 */
export async function createLeaseStore(
  opts: CreateLeaseStoreOptions = {},
): Promise<LeaseStore> {
  const kind = resolveMessageStoreKind(opts.kind);
  if (kind === 'ddb-v2') throw new Error('ddb-v2 requires the transactional delivery store; legacy adapters cannot be mixed');
  if (cachedLease && !opts.forceNew) return cachedLease;
  let store: LeaseStore;
  if (kind === 'ddb') {
    store = new DdbLeaseStore(opts.ddb);
  } else {
    store = new InMemoryLeaseStore();
  }
  await initializeStore(store);
  logger.info({ kind }, 'LeaseStore initialized');
  if (!opts.forceNew) cachedLease = store;
  return store;
}

/**
 * MQ-Phase 3 — durable DLQ store. Same env-var gate as MessageStore +
 * LeaseStore. Persists DLQ rows + redrive audit log in the same DDB
 * table.
 */
export async function createDlqStore(
  opts: CreateDlqStoreOptions = {},
): Promise<DlqStore> {
  const kind = resolveMessageStoreKind(opts.kind);
  if (kind === 'ddb-v2') throw new Error('ddb-v2 requires the transactional delivery store; legacy adapters cannot be mixed');
  if (cachedDlq && !opts.forceNew) return cachedDlq;
  let store: DlqStore;
  if (kind === 'ddb') {
    store = new DdbDlqStore(opts.ddb);
  } else {
    store = new InMemoryDlqStore();
  }
  await initializeStore(store);
  logger.info({ kind }, 'DlqStore initialized');
  if (!opts.forceNew) cachedDlq = store;
  return store;
}

/**
 * MQ-Phase 6 — durable queue metadata store. Same env-var gate as the
 * other Ddb* stores. Schema co-exists with DdbMessageStore.putQueueConfig
 * (PK = "queue#<name>", SK = "config") so they interoperate.
 */
export async function createQueueMetadataStore(
  opts: CreateQueueMetadataStoreOptions = {},
): Promise<QueueMetadataStore> {
  const kind = resolveMessageStoreKind(opts.kind);
  if (kind === 'ddb-v2') throw new Error('ddb-v2 requires the transactional delivery store; legacy adapters cannot be mixed');
  if (cachedQueueMetadata && !opts.forceNew) return cachedQueueMetadata;
  let store: QueueMetadataStore;
  if (kind === 'ddb') {
    store = new DdbQueueMetadataStore(opts.ddb);
  } else {
    store = new InMemoryQueueMetadataStore();
  }
  await initializeStore(store);
  logger.info({ kind }, 'QueueMetadataStore initialized');
  if (!opts.forceNew) cachedQueueMetadata = store;
  return store;
}

/**
 * MQ-Phase 6 — durable consumer-offset store. Same env-var gate as the
 * other Ddb* stores. Persists committed offsets in a dedicated
 * partition (PK = "offset#<groupId>").
 */
export async function createConsumerOffsetStore(
  opts: CreateConsumerOffsetStoreOptions = {},
): Promise<ConsumerOffsetStore> {
  const kind = resolveMessageStoreKind(opts.kind);
  if (kind === 'ddb-v2') throw new Error('ddb-v2 requires the transactional delivery store; legacy adapters cannot be mixed');
  if (cachedConsumerOffsets && !opts.forceNew) return cachedConsumerOffsets;
  let store: ConsumerOffsetStore;
  if (kind === 'ddb') {
    store = new DdbConsumerOffsetStore(opts.ddb);
  } else {
    store = new InMemoryConsumerOffsetStore();
  }
  await initializeStore(store);
  logger.info({ kind }, 'ConsumerOffsetStore initialized');
  if (!opts.forceNew) cachedConsumerOffsets = store;
  return store;
}

/** Test-only: clear the cached singleton. */
export function _resetMessageStoreCache(): void {
  cached = null;
  cachedLease = null;
  cachedDlq = null;
  cachedQueueMetadata = null;
  cachedConsumerOffsets = null;
}

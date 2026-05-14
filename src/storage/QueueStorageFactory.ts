// QueueStorageFactory — choose the MessageStore adapter (MQ-Phase 1).
//
// Selection precedence:
//   1. Explicit `kind` argument (tests).
//   2. `MESSAGE_QUEUE_STORE` env var ("memory" | "ddb").
//   3. Default: "memory" (backwards-compat for the 69 existing tests +
//      anyone running message-queue today).
//
// Returns a singleton-per-process by default to avoid opening multiple
// DDB clients. Tests can pass `forceNew: true` for isolation.

import logger from '../logger.js';
import { DdbDlqStore, type DdbDlqStoreOptions } from './DdbDlqStore.js';
import { DdbLeaseStore, type DdbLeaseStoreOptions } from './DdbLeaseStore.js';
import { DdbMessageStore, type DdbMessageStoreOptions } from './DdbMessageStore.js';
import { InMemoryDlqStore } from './InMemoryDlqStore.js';
import { InMemoryLeaseStore } from './InMemoryLeaseStore.js';
import { InMemoryMessageStore } from './InMemoryMessageStore.js';
import type { DlqStore } from './DlqStore.js';
import type { LeaseStore } from './LeaseStore.js';
import type { MessageStore } from './MessageStore.js';

export type MessageStoreKind = 'memory' | 'ddb';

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

let cached: MessageStore | null = null;
let cachedLease: LeaseStore | null = null;
let cachedDlq: DlqStore | null = null;

export function resolveMessageStoreKind(
  override?: MessageStoreKind,
): MessageStoreKind {
  if (override) return override;
  const raw = (process.env.MESSAGE_QUEUE_STORE ?? '').toLowerCase().trim();
  if (raw === 'ddb' || raw === 'dynamodb' || raw === 'dynamo') return 'ddb';
  return 'memory';
}

export async function createMessageStore(
  opts: CreateMessageStoreOptions = {},
): Promise<MessageStore> {
  if (cached && !opts.forceNew) return cached;

  const kind = resolveMessageStoreKind(opts.kind);
  let store: MessageStore;
  if (kind === 'ddb') {
    store = new DdbMessageStore(opts.ddb);
  } else {
    store = new InMemoryMessageStore();
  }
  await store.init();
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
  if (cachedLease && !opts.forceNew) return cachedLease;
  const kind = resolveMessageStoreKind(opts.kind);
  let store: LeaseStore;
  if (kind === 'ddb') {
    store = new DdbLeaseStore(opts.ddb);
  } else {
    store = new InMemoryLeaseStore();
  }
  await store.init();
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
  if (cachedDlq && !opts.forceNew) return cachedDlq;
  const kind = resolveMessageStoreKind(opts.kind);
  let store: DlqStore;
  if (kind === 'ddb') {
    store = new DdbDlqStore(opts.ddb);
  } else {
    store = new InMemoryDlqStore();
  }
  await store.init();
  logger.info({ kind }, 'DlqStore initialized');
  if (!opts.forceNew) cachedDlq = store;
  return store;
}

/** Test-only: clear the cached singleton. */
export function _resetMessageStoreCache(): void {
  cached = null;
  cachedLease = null;
  cachedDlq = null;
}

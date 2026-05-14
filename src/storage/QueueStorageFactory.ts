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
import { DdbMessageStore, type DdbMessageStoreOptions } from './DdbMessageStore.js';
import { InMemoryMessageStore } from './InMemoryMessageStore.js';
import type { MessageStore } from './MessageStore.js';

export type MessageStoreKind = 'memory' | 'ddb';

export interface CreateMessageStoreOptions {
  kind?: MessageStoreKind;
  ddb?: DdbMessageStoreOptions;
  forceNew?: boolean;
}

let cached: MessageStore | null = null;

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

/** Test-only: clear the cached singleton. */
export function _resetMessageStoreCache(): void {
  cached = null;
}

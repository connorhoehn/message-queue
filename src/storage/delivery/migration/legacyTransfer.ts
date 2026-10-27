import { createHash } from "node:crypto";
import { gunzipSync } from "node:zlib";
import {
  BatchGetCommand,
  BatchWriteCommand,
  GetCommand,
  QueryCommand,
  ScanCommand,
  type DynamoDBDocumentClient,
} from "@aws-sdk/lib-dynamodb";
import type { QueueConfiguration } from "../../../types/index.js";
import type { DeliveryQueue } from "../DeliveryStore.js";
import type { DdbDeliveryStore } from "../DdbDeliveryStore.js";
import { deadLetterTarget, deliveryConfiguration } from "../configuration.js";
import {
  appendKey,
  importPrefix,
  partition,
  pointerKey,
  type AppendRow,
  type DeliveryRow,
  type ImportRow,
  type Key,
  type QueueRow,
} from "../records.js";

// Moves queue contents between the legacy body store (MESSAGE_QUEUE_STORE=ddb)
// and the transactional v2 store, in both directions. It is an operator step
// for a stopped fleet: no broker may write either table while it runs, and
// both directions detect a writer by rereading their source afterwards.
// Legacy rows are never deleted by an import; they are the rollback source.

export interface TableHandle {
  client: DynamoDBDocumentClient;
  tableName: string;
}

export interface TransferOptions {
  legacy: TableHandle;
  delivery: TableHandle & { store: DdbDeliveryStore };
  /** Limit the transfer to these queue names; default every queue found. */
  queues?: string[];
  now?: () => number;
}

interface LegacyMessage {
  id: string;
  sk: string;
  enqueuedAtMs: number;
}

interface LegacyQueue {
  name: string;
  config: QueueConfiguration | null;
  messages: LegacyMessage[];
  liveLeases: number;
  expiredLeases: number;
}

export interface LegacySnapshot {
  queues: Map<string, LegacyQueue>;
  /** Rows the transfer reports but never carries: they have no v2 meaning. */
  retained: {
    dlqRecords: number;
    redriveAudit: number;
    consumerOffsets: number;
    adminAudit: number;
    unrecognized: number;
  };
}

const LEGACY_MSG = "msg#";
const LEGACY_LEASE = "lease#";
const pad = (value: number) => String(value).padStart(16, "0");

async function* paged<T extends { Items?: unknown[]; LastEvaluatedKey?: Record<string, unknown> }>(
  fetch: (start?: Record<string, unknown>) => Promise<T>,
): AsyncGenerator<Record<string, unknown>> {
  let start: Record<string, unknown> | undefined;
  do {
    const page = await fetch(start);
    for (const item of page.Items ?? []) yield item as Record<string, unknown>;
    start = page.LastEvaluatedKey;
  } while (start);
}

/** Whole-table read of keys and timestamps; message bodies are not read. */
export async function scanLegacy(
  legacy: TableHandle,
  now = Date.now(),
): Promise<LegacySnapshot> {
  const queues = new Map<string, LegacyQueue>();
  const retained = { dlqRecords: 0, redriveAudit: 0, consumerOffsets: 0, adminAudit: 0, unrecognized: 0 };
  const queue = (name: string) => {
    let entry = queues.get(name);
    if (!entry) queues.set(name, (entry = { name, config: null, messages: [], liveLeases: 0, expiredLeases: 0 }));
    return entry;
  };
  const items = paged((ExclusiveStartKey) =>
    legacy.client.send(
      new ScanCommand({
        TableName: legacy.tableName,
        ConsistentRead: true,
        ProjectionExpression: "pk, sk, id, enqueuedAtMs, claimedUntilMs, config",
        ExclusiveStartKey,
      }),
    ),
  );
  for await (const item of items) {
    const pk = String(item.pk), sk = String(item.sk);
    if (pk.startsWith("queue#")) {
      const entry = queue(pk.slice("queue#".length));
      if (sk === "config") entry.config = item.config as QueueConfiguration;
      else if (sk.startsWith(LEGACY_MSG))
        entry.messages.push({ id: String(item.id), sk, enqueuedAtMs: Number(item.enqueuedAtMs) });
      else if (sk.startsWith(LEGACY_LEASE)) {
        if (Number(item.claimedUntilMs) > now) entry.liveLeases++;
        else entry.expiredLeases++;
      } else retained.unrecognized++;
    } else if (pk.startsWith("dlq#")) retained.dlqRecords++;
    else if (pk.startsWith("redrive-log#")) retained.redriveAudit++;
    else if (pk.startsWith("offset#")) retained.consumerOffsets++;
    else if (pk === "audit#log") retained.adminAudit++;
    else retained.unrecognized++;
  }
  for (const entry of queues.values()) entry.messages.sort((a, b) => a.sk.localeCompare(b.sk));
  return { queues, retained };
}

/** Order-free identity of a queue's message set, for detecting a concurrent writer. */
const digest = (ids: Iterable<string>) =>
  createHash("sha256").update([...ids].sort().join("\n")).digest("hex");

interface LegacyInternalMessage {
  message_id?: string;
  body: string;
  attributes?: Record<string, string>;
  system_attributes?: Record<string, string>;
  sent_timestamp?: string;
  message_group_id?: string;
  message_deduplication_id?: string;
  sequence_number?: string;
}
interface LegacyEnvelope {
  id: string;
  body: LegacyInternalMessage;
  enqueuedAtMs?: number;
  groupId?: string;
  dedupKey?: string;
  delayUntilMs?: number;
}

/** A legacy row in v2 terms. Its times come from the row, never today's config defaults. */
export function fromLegacyEnvelope(
  envelope: LegacyEnvelope,
  config: QueueConfiguration,
) {
  const message = envelope.body;
  const { Compressed, ...systemAttributes } = message.system_attributes ?? {};
  // v2 stores bodies as sent; the legacy broker gzipped large ones on request.
  const body = Compressed === "true"
    ? gunzipSync(Buffer.from(message.body, "base64")).toString("utf8")
    : message.body;
  const enqueuedAt = Number(envelope.enqueuedAtMs);
  const sentAt = Number.isFinite(Date.parse(message.sent_timestamp ?? ""))
    ? Date.parse(message.sent_timestamp!)
    : enqueuedAt;
  if (!Number.isFinite(sentAt))
    throw new Error(`legacy message ${envelope.id} has no send time`);
  return {
    sourceId: envelope.id,
    body,
    attributes: message.attributes ?? {},
    systemAttributes,
    groupId: envelope.groupId ?? message.message_group_id,
    dedupId: envelope.dedupKey ?? message.message_deduplication_id,
    sentAt,
    eligibleAt: Math.max(sentAt, Number(envelope.delayUntilMs) || 0),
    expiresAt: sentAt + config.message_retention_period_seconds * 1000,
    /** Legacy FIFO order: enqueue time, then the broker's own sequence. */
    order: [Number.isFinite(enqueuedAt) ? enqueuedAt : sentAt, Number(message.sequence_number) || 0] as const,
  };
}

export type Refusal =
  | "missing-configuration"
  | "unsupported-configuration"
  | "live-attempts"
  | "configuration-conflict"
  | "v2-has-other-writes"
  | "dead-letter-target-missing"
  | "subscriptions"
  | "delay-would-be-lost";

export interface ImportQueueResult {
  queue: string;
  refused?: Refusal;
  detail?: string;
  legacyMessages: number;
  expired: number;
  importable: number;
  alreadyImported: number;
  imported: number;
  liveLeases: number;
  v2?: { generation: string; created: boolean; ledger: number; nextSequence: number; ready: number; inFlight: number; delayed: number };
  verified?: boolean;
  failures: string[];
}

export interface ImportReport {
  mode: "dry-run" | "apply";
  queues: ImportQueueResult[];
  retained: LegacySnapshot["retained"];
  /** Queues whose legacy rows changed while the import ran: a writer is still live. */
  legacyChanged: string[];
  ok: boolean;
}

async function ledgerIds(delivery: TableHandle, queue: DeliveryQueue): Promise<Set<string>> {
  const ids = new Set<string>();
  const items = paged((ExclusiveStartKey) =>
    delivery.client.send(
      new QueryCommand({
        TableName: delivery.tableName,
        ConsistentRead: true,
        KeyConditionExpression: "pk = :pk AND begins_with(sk, :prefix)",
        ExpressionAttributeValues: { ":pk": partition(queue), ":prefix": importPrefix },
        ProjectionExpression: "sourceId",
        ExclusiveStartKey,
      }),
    ),
  );
  for await (const item of items) ids.add(String((item as unknown as ImportRow).sourceId));
  return ids;
}

async function queueRow(delivery: TableHandle, name: string): Promise<QueueRow | null> {
  const result = await delivery.client.send(
    new GetCommand({ TableName: delivery.tableName, Key: pointerKey(name), ConsistentRead: true }),
  );
  return (result.Item as QueueRow | undefined) ?? null;
}

/** Dead-letter targets first: v2 refuses a policy whose target does not exist yet. */
function dependencyOrder(queues: LegacyQueue[]): LegacyQueue[] {
  const byName = new Map(queues.map((queue) => [queue.name, queue]));
  const ordered: LegacyQueue[] = [];
  const seen = new Set<string>();
  const visit = (queue: LegacyQueue, depth = 0) => {
    if (seen.has(queue.name) || depth > 32) return;
    seen.add(queue.name);
    const policy = queue.config?.redrive_policy;
    const target = policy && byName.get(deadLetterTarget(policy.dead_letter_target_arn));
    if (target) visit(target, depth + 1);
    ordered.push(queue);
  };
  for (const queue of queues) visit(queue);
  return ordered;
}

async function readLegacyMessages(legacy: TableHandle, name: string, config: QueueConfiguration) {
  const out: ReturnType<typeof fromLegacyEnvelope>[] = [];
  const items = paged((ExclusiveStartKey) =>
    legacy.client.send(
      new QueryCommand({
        TableName: legacy.tableName,
        ConsistentRead: true,
        KeyConditionExpression: "pk = :pk AND begins_with(sk, :prefix)",
        ExpressionAttributeValues: { ":pk": `queue#${name}`, ":prefix": LEGACY_MSG },
        ExclusiveStartKey,
      }),
    ),
  );
  for await (const item of items)
    out.push(fromLegacyEnvelope(JSON.parse(String(item.envelope)) as LegacyEnvelope, config));
  return out.sort((a, b) => a.order[0] - b.order[0] || a.order[1] - b.order[1] || a.sourceId.localeCompare(b.sourceId));
}

/**
 * Legacy -> v2. Dry-run unless `apply`. Each queue is checked, created under a
 * fresh generation (or resumed when only an earlier run of this import wrote
 * it) and filled in legacy order. A message is imported once however many
 * times this runs. Verification compares the ledger, the v2 sequence and v2's
 * own counts with what the legacy rows hold.
 */
export async function importLegacy(
  options: TransferOptions,
  flags: { apply?: boolean; acceptLiveAttempts?: boolean } = {},
): Promise<ImportReport> {
  const now = options.now ?? Date.now;
  const { legacy, delivery } = options;
  const before = await scanLegacy(legacy, now());
  const selected = [...before.queues.values()].filter(
    (queue) => !options.queues || options.queues.includes(queue.name),
  );
  const planned = new Set(selected.map((queue) => queue.name));
  const results: ImportQueueResult[] = [];
  const blocked = new Set<string>();
  for (const queue of dependencyOrder(selected)) {
    const result: ImportQueueResult = {
      queue: queue.name,
      legacyMessages: queue.messages.length,
      expired: 0,
      importable: 0,
      alreadyImported: 0,
      imported: 0,
      liveLeases: queue.liveLeases,
      failures: [],
    };
    results.push(result);
    const refuse = (refused: Refusal, detail: string) => {
      result.refused = refused;
      result.detail = detail;
      blocked.add(queue.name);
    };
    if (!queue.config) {
      refuse("missing-configuration", "message rows without a queue configuration row");
      continue;
    }
    // Retention and policy as the v2 queue will hold them.
    let config: QueueConfiguration;
    try {
      config = deliveryConfiguration(queue.name, queue.config) as QueueConfiguration;
    } catch (error) {
      refuse("unsupported-configuration", (error as Error).message);
      continue;
    }
    if (queue.liveLeases > 0 && !flags.acceptLiveAttempts) {
      refuse("live-attempts", `${queue.liveLeases} unexpired lease(s): those messages would be delivered again`);
      continue;
    }
    const policy = config.redrive_policy;
    const target = policy && deadLetterTarget(policy.dead_letter_target_arn);
    if (target && (blocked.has(target) || (!planned.has(target) && !(await queueRow(delivery, target))))) {
      refuse("dead-letter-target-missing", `dead-letter target ${target} is not imported`);
      continue;
    }
    const existing = await delivery.store.getQueue(queue.name);
    if (existing) {
      const { conflicts } = await delivery.store.ensureQueue(queue.name, config);
      if (conflicts.length) {
        refuse("configuration-conflict", conflicts.map((c) => c.field).join(", "));
        continue;
      }
      const row = await queueRow(delivery, queue.name);
      const ledger = await ledgerIds(delivery, existing);
      if (row?.nextSequence !== ledger.size) {
        refuse("v2-has-other-writes", `v2 sequence ${row?.nextSequence} but ${ledger.size} imported`);
        continue;
      }
    }
    if (!flags.apply) {
      const messages = await readLegacyMessages(legacy, queue.name, config);
      const ledger = existing ? await ledgerIds(delivery, existing) : new Set<string>();
      for (const message of messages) {
        if (message.expiresAt <= now()) result.expired++;
        else if (ledger.has(message.sourceId)) result.alreadyImported++;
        else result.importable++;
      }
      result.importable += result.alreadyImported;
      continue;
    }
    const { queue: v2, created } = await delivery.store.ensureQueue(queue.name, config);
    const messages = await readLegacyMessages(legacy, queue.name, config);
    const expected = new Set<string>();
    for (const message of messages) {
      if (message.expiresAt <= now()) {
        result.expired++;
        continue;
      }
      expected.add(message.sourceId);
      try {
        const { order: _order, ...record } = message;
        const outcome = await delivery.store.importMessage(v2, record);
        if (outcome === "imported") result.imported++;
        else result.alreadyImported++;
      } catch (error) {
        result.failures.push(`${message.sourceId}: ${(error as Error).message}`);
      }
    }
    result.importable = expected.size;
    const ledger = await ledgerIds(delivery, v2);
    const row = await queueRow(delivery, queue.name);
    const counts = await delivery.store.inspect(v2);
    result.v2 = {
      generation: v2.generation,
      created,
      ledger: ledger.size,
      nextSequence: row?.nextSequence ?? -1,
      ...counts,
    };
    const missing = [...expected].filter((id) => !ledger.has(id));
    if (missing.length) result.failures.push(`${missing.length} legacy message(s) have no ledger row`);
    if (row?.nextSequence !== ledger.size)
      result.failures.push("v2 sequence does not match the ledger: another writer used the queue");
    // Holds in the cutover window, before any v2 consumer runs.
    if (counts.ready + counts.inFlight + counts.delayed !== expected.size)
      result.failures.push(`v2 holds ${counts.ready + counts.inFlight + counts.delayed} live message(s), legacy ${expected.size}`);
    result.verified = result.failures.length === 0;
  }
  const after = await scanLegacy(legacy, now());
  const legacyChanged = selected
    .filter((queue) => digest(queue.messages.map((m) => m.id)) !== digest((after.queues.get(queue.name)?.messages ?? []).map((m) => m.id)))
    .map((queue) => queue.name);
  return {
    mode: flags.apply ? "apply" : "dry-run",
    queues: results,
    retained: before.retained,
    legacyChanged,
    ok: legacyChanged.length === 0
      && results.every((r) => !r.refused && r.failures.length === 0 && (!flags.apply || r.verified)),
  };
}

export interface ReverseQueueResult {
  queue: string;
  refused?: Refusal;
  detail?: string;
  pending: number;
  delayed: number;
  /** Pending in v2 and absent from legacy: written back. */
  restore: number;
  /** Imported, then acknowledged or dead-lettered in v2: removed from legacy. */
  remove: number;
  /** In legacy but never imported (expired at import time): left alone. */
  legacyOnly: number;
  configurationRestored: boolean;
  verified?: boolean;
  failures: string[];
}

export interface ReverseReport {
  mode: "dry-run" | "apply";
  queues: ReverseQueueResult[];
  /** Queues whose v2 state changed while the transfer ran: a broker is still live. */
  v2Changed: string[];
  ok: boolean;
}

interface V2Pending {
  sequence: number;
  messageId: string;
  eligibleAt: number;
}

async function v2State(delivery: TableHandle, queue: DeliveryQueue, now: number) {
  const prefixed = (prefix: string, projection: string) =>
    paged((ExclusiveStartKey) =>
      delivery.client.send(
        new QueryCommand({
          TableName: delivery.tableName,
          ConsistentRead: true,
          KeyConditionExpression: "pk = :pk AND begins_with(sk, :prefix)",
          ExpressionAttributeValues: { ":pk": partition(queue), ":prefix": prefix },
          ProjectionExpression: projection,
          ExpressionAttributeNames: projection.includes("#sequence") ? { "#sequence": "sequence" } : undefined,
          ExclusiveStartKey,
        }),
      ),
    );
  let subscriptions = 0;
  for await (const _row of prefixed("s#", "sk")) subscriptions++;
  const pending: V2Pending[] = [];
  for await (const item of prefixed("d#default#", "#sequence, messageId, eligibleAt, expiresAt")) {
    if (Number(item.expiresAt) <= now) continue;
    const row = item as unknown as DeliveryRow;
    pending.push({ sequence: row.sequence, messageId: row.messageId, eligibleAt: row.eligibleAt });
  }
  const row = await queueRow(delivery, queue.name);
  return {
    pending: pending.sort((a, b) => a.sequence - b.sequence),
    subscriptions,
    fingerprint: `${row?.nextSequence}:${digest(pending.map((p) => p.messageId))}`,
  };
}

async function appendRows(delivery: TableHandle, queue: DeliveryQueue, sequences: number[]) {
  const rows = new Map<number, AppendRow>();
  for (let i = 0; i < sequences.length; i += 100) {
    let keys: Key[] = sequences.slice(i, i + 100).map((sequence) => appendKey(queue, sequence));
    for (let attempt = 0; keys.length && attempt < 8; attempt++) {
      const result = await delivery.client.send(
        new BatchGetCommand({ RequestItems: { [delivery.tableName]: { Keys: keys, ConsistentRead: true } } }),
      );
      for (const item of result.Responses?.[delivery.tableName] ?? [])
        rows.set((item as AppendRow).sequence, item as AppendRow);
      keys = (result.UnprocessedKeys?.[delivery.tableName]?.Keys ?? []) as Key[];
    }
    if (keys.length) throw new Error("append rows stayed unprocessed after retries");
  }
  return rows;
}

async function batchWrite(legacy: TableHandle, requests: Record<string, unknown>[]) {
  for (let i = 0; i < requests.length; i += 25) {
    let chunk = requests.slice(i, i + 25);
    for (let attempt = 0; chunk.length && attempt < 8; attempt++) {
      const result = await legacy.client.send(
        new BatchWriteCommand({ RequestItems: { [legacy.tableName]: chunk as never } }),
      );
      chunk = (result.UnprocessedItems?.[legacy.tableName] ?? []) as Record<string, unknown>[];
    }
    if (chunk.length) throw new Error("legacy writes stayed unprocessed after retries");
  }
}

/** The legacy row a v2 message would have had, so the legacy broker hydrates it. */
function legacyItem(name: string, append: AppendRow, enqueuedAtMs: number) {
  const envelope = {
    id: append.messageId,
    body: {
      message_id: append.messageId,
      body: append.body,
      attributes: append.attributes,
      system_attributes: append.systemAttributes,
      md5_of_body: append.md5,
      sent_timestamp: new Date(append.sentAt).toISOString(),
      approximate_receive_count: 0,
      message_group_id: append.groupId,
      message_deduplication_id: append.dedupId,
      ...(append.groupId ? { sequence_number: String(append.sequence) } : {}),
    },
    attributes: append.attributes,
    enqueuedAtMs,
    attemptCount: 0,
    groupId: append.groupId,
    dedupKey: append.dedupId,
  };
  return {
    pk: `queue#${name}`,
    sk: `${LEGACY_MSG}${pad(enqueuedAtMs)}#${append.messageId}`,
    id: append.messageId,
    enqueuedAtMs,
    envelope: JSON.stringify(envelope),
    ttl: Math.floor(append.expiresAt / 1000),
  };
}

/**
 * v2 -> legacy, the rollback after v2 has served traffic. Afterwards each
 * legacy queue holds exactly v2's pending messages (plus legacy rows the import
 * never carried). Refuses queues with durable subscriptions, which legacy
 * cannot represent, and delayed messages unless `acceptDelayLoss`: the legacy
 * broker delivers every persisted row as soon as it boots. One refused queue
 * stops the whole apply.
 */
export async function reverseTransfer(
  options: TransferOptions,
  flags: { apply?: boolean; acceptDelayLoss?: boolean } = {},
): Promise<ReverseReport> {
  const now = options.now ?? Date.now;
  const { legacy, delivery } = options;
  const v2Queues = (await delivery.store.listQueues()).filter(
    (queue) => !options.queues || options.queues.includes(queue.name),
  );
  const legacySnapshot = await scanLegacy(legacy, now());
  const results: ReverseQueueResult[] = [];
  const fingerprints = new Map<string, string>();
  const plans = new Map<string, {
    queue: DeliveryQueue;
    restore: V2Pending[];
    remove: string[];
    legacyIds: Map<string, string>;
    result: ReverseQueueResult;
  }>();
  for (const queue of v2Queues) {
    const state = await v2State(delivery, queue, now());
    fingerprints.set(queue.name, state.fingerprint);
    const ledger = await ledgerIds(delivery, queue);
    const legacyQueue = legacySnapshot.queues.get(queue.name);
    const legacyIds = new Map((legacyQueue?.messages ?? []).map((m) => [m.id, m.sk]));
    const pendingIds = new Set(state.pending.map((p) => p.messageId));
    const restore = state.pending.filter((p) => !legacyIds.has(p.messageId));
    const remove = [...legacyIds.keys()].filter((id) => ledger.has(id) && !pendingIds.has(id));
    const delayed = state.pending.filter((p) => p.eligibleAt > now()).length;
    const result: ReverseQueueResult = {
      queue: queue.name,
      pending: state.pending.length,
      delayed,
      restore: restore.length,
      remove: remove.length,
      legacyOnly: [...legacyIds.keys()].filter((id) => !ledger.has(id) && !pendingIds.has(id)).length,
      configurationRestored: !legacyQueue?.config,
      failures: [],
    };
    results.push(result);
    if (state.subscriptions > 0) {
      result.refused = "subscriptions";
      result.detail = `${state.subscriptions} durable subscription(s); legacy has no equivalent`;
      continue;
    }
    if (delayed > 0 && !flags.acceptDelayLoss) {
      result.refused = "delay-would-be-lost";
      result.detail = `${delayed} delayed message(s) would be delivered at legacy boot`;
      continue;
    }
    plans.set(queue.name, { queue, restore, remove, legacyIds, result });
  }
  // A rollback is all or nothing: one refused queue keeps every table as it was.
  const refusedAny = results.some((r) => r.refused);
  for (const { queue, restore, remove, legacyIds, result } of plans.values()) {
    if (!flags.apply || refusedAny) break;
    const appends = await appendRows(delivery, queue, restore.map((p) => p.sequence));
    // Legacy orders by enqueue time; keep v2's sequence order strictly.
    let previous = 0;
    const writes: Record<string, unknown>[] = [];
    for (const pending of restore) {
      const append = appends.get(pending.sequence);
      if (!append) {
        result.failures.push(`append row ${pending.sequence} is missing`);
        continue;
      }
      previous = Math.max(append.sentAt, previous + 1);
      writes.push({ PutRequest: { Item: legacyItem(queue.name, append, previous) } });
    }
    for (const id of remove)
      writes.push({ DeleteRequest: { Key: { pk: `queue#${queue.name}`, sk: legacyIds.get(id) } } });
    if (result.configurationRestored)
      writes.push({
        PutRequest: {
          Item: { pk: `queue#${queue.name}`, sk: "config", config: queue.configuration, updatedAt: now() },
        },
      });
    if (result.failures.length === 0) await batchWrite(legacy, writes);
  }
  const v2Changed: string[] = [];
  const legacyAfter = flags.apply ? await scanLegacy(legacy, now()) : legacySnapshot;
  for (const queue of v2Queues) {
    const state = await v2State(delivery, queue, now());
    if (state.fingerprint !== fingerprints.get(queue.name)) v2Changed.push(queue.name);
    const result = results.find((r) => r.queue === queue.name)!;
    if (!flags.apply || refusedAny || result.failures.length) continue;
    const ledger = await ledgerIds(delivery, queue);
    const expected = new Set(state.pending.map((p) => p.messageId));
    const held = (legacyAfter.queues.get(queue.name)?.messages ?? []).map((m) => m.id)
      .filter((id) => expected.has(id) || ledger.has(id));
    if (held.length !== expected.size || held.some((id) => !expected.has(id)))
      result.failures.push(`legacy holds ${held.length} of v2's ${expected.size} pending message(s)`);
    result.verified = result.failures.length === 0;
  }
  return {
    mode: flags.apply ? "apply" : "dry-run",
    queues: results,
    v2Changed,
    ok: v2Changed.length === 0
      && results.every((r) => !r.refused && r.failures.length === 0 && (!flags.apply || r.verified)),
  };
}

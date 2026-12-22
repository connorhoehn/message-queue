import { setTimeout as sleep } from "node:timers/promises";
import {
  BatchWriteCommand,
  GetCommand,
  ScanCommand,
  type DynamoDBDocumentClient,
} from "@aws-sdk/lib-dynamodb";
import { pointerKey, type Key, type QueueRow } from "./records.js";

/**
 * Removes the rows of deleted ddb-v2 queues: those deleted before deletion did
 * this itself, and those whose cleanup was cut short.
 *
 * Safe while brokers run. A queue's pointer is written before any row of its
 * partition, every row is written in a transaction that checks the pointer, and
 * a generation is never reused. So a partition whose generation is not the
 * pointer's once one of its rows has been seen can never be live again.
 */
export interface DeletedQueueCleanupOptions {
  client: DynamoDBDocumentClient;
  tableName: string;
  /** Delete the rows. Without it the run only counts them. */
  apply?: boolean;
  /** Stop after reading this many rows. */
  maxRows?: number;
  /** Continue where an earlier report stopped. */
  from?: Key;
  signal?: AbortSignal;
  /** Called after each page, so a caller can resume a run that failed. */
  onPage?: (report: DeletedQueueCleanupReport) => void;
}
export interface DeletedQueueCleanupReport {
  /** Rows of deleted queues, by partition. Removed when `apply` is set. */
  queues: Array<{ name: string; generation: string; rows: number }>;
  /** Rows read, live ones included. */
  read: number;
  /** Rows inside a deleted queue's partition with an unknown sort key; left alone. */
  unrecognised: number;
  /** Where to continue; absent when the whole table was covered. */
  next?: Key;
}

const PAGE = 100;
const BATCH = 25;
const RETRIES = 8;
const PARTITION =
  /^v2#queue#([^#]+)#([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})$/;
/** Append, delivery, receipt, group, deduplication, subscription, member, import, transfer. */
const ROW = /^[adrgxsmit]#./;
/** Sorts after every sort key this store writes. */
const PARTITION_END = "\u{10FFFF}";

export async function cleanupDeletedQueues(
  options: DeletedQueueCleanupOptions,
): Promise<DeletedQueueCleanupReport> {
  const { client, tableName, signal, maxRows = 100_000 } = options;
  const report: DeletedQueueCleanupReport = {
    queues: [],
    read: 0,
    unrecognised: 0,
    next: options.from,
  };
  type Deleted = DeletedQueueCleanupReport["queues"][number];
  let seen: { pk: string; deleted: Deleted | null } | undefined;

  const inspect = async (pk: string): Promise<Deleted | null> => {
    const [, name, generation] = PARTITION.exec(pk) ?? [];
    if (!name || !generation) return null;
    // Read after a row of the partition was seen; the order is what makes this safe.
    const { Item } = await client.send(
      new GetCommand({
        TableName: tableName,
        Key: pointerKey(name),
        ConsistentRead: true,
      }),
      { abortSignal: signal },
    );
    const pointer = Item as QueueRow | undefined;
    if (
      pointer &&
      (pointer.schemaVersion !== 2 || pointer.generation === generation)
    )
      return null;
    return { name, generation, rows: 0 };
  };

  const remove = async (keys: Key[]) => {
    let pending = keys.map(({ pk, sk }) => ({
      DeleteRequest: { Key: { pk, sk } },
    }));
    for (let attempt = 0; pending.length; attempt++) {
      if (attempt > RETRIES)
        throw new Error(
          `Storage left ${pending.length} delete(s) unprocessed after ${attempt} attempts`,
        );
      if (attempt) await sleep(25 * 2 ** attempt, undefined, { signal });
      const result = await client.send(
        new BatchWriteCommand({ RequestItems: { [tableName]: pending } }),
        { abortSignal: signal },
      );
      pending = (result.UnprocessedItems?.[tableName] ?? []) as typeof pending;
    }
  };

  do {
    signal?.throwIfAborted();
    const page = await client.send(
      new ScanCommand({
        TableName: tableName,
        ConsistentRead: true,
        ProjectionExpression: "pk, sk",
        ExclusiveStartKey: report.next,
        Limit: Math.min(PAGE, maxRows - report.read),
      }),
      { abortSignal: signal },
    );
    const doomed: Array<{ key: Key; queue: Deleted }> = [];
    for (const key of (page.Items ?? []) as Key[]) {
      report.read++;
      if (seen?.pk !== key.pk)
        seen = { pk: key.pk, deleted: await inspect(key.pk) };
      if (!seen.deleted) continue;
      if (ROW.test(key.sk)) doomed.push({ key, queue: seen.deleted });
      else report.unrecognised++;
    }
    for (let i = 0; i < doomed.length; i += BATCH) {
      const batch = doomed.slice(i, i + BATCH);
      if (options.apply) await remove(batch.map(({ key }) => key));
      for (const { queue } of batch) {
        if (!queue.rows++) report.queues.push(queue);
      }
    }
    const last = page.LastEvaluatedKey as Key | undefined;
    // The rest of a partition that stays is not worth reading: a live queue
    // holds every retained body. Any key is a valid position to start from.
    report.next =
      last && seen?.pk === last.pk && !seen.deleted
        ? { pk: last.pk, sk: PARTITION_END }
        : last;
    options.onPage?.(report);
  } while (report.next && report.read < maxRows);
  return report;
}

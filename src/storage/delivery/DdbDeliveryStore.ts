import { createHash, randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import {
  GetCommand,
  QueryCommand,
  TransactWriteCommand,
  type DynamoDBDocumentClient,
} from "@aws-sdk/lib-dynamodb";
import { subscriptionHandle } from "./subscriptionValidation.js";
import { DdbSubscriptions } from "./DdbSubscriptions.js";
import logger from "../../logger.js";
import type { SubscriptionHandle } from "../../client/types.cjs";
import {
  DeliveryStoreError,
  type DeliveryStore,
  type DeliveryQueue,
  type DeliveryWriteOptions,
  type EnqueueDelivery,
  type ReceiveDelivery,
  type DeliveryPage,
  type ImportDelivery,
} from "./DeliveryStore.js";
import {
  boundedInteger,
  configurationConflicts,
  deliveryConfiguration,
  deadLetterTarget,
} from "./configuration.js";

import {
  type Key,
  type Write,
  type QueueRow,
  type SubscriptionRow,
  type DeliveryRow,
  type AppendRow,
  type ReceiptRow,
  type GroupRow,
  type DedupRow,
  type AcceptedDelivery,
  type ImportRow,
  directory,
  scopeName,
  deliveryPrefix,
  subscriptionKey,
  partition,
  pointerKey,
  deliveryKey,
  appendKey,
  receiptKey,
  importKey,
  publicQueue,
  deliveryTtl,
} from "./records.js";
import {
  groupKey,
  dedupKey,
  appendGroupWrites,
  headGuard,
  removeHeadWrite,
} from "./fifo.js";

export interface DdbDeliveryStoreOptions {
  /** Connection/table lifecycle belongs to the host; this store never creates tables. */
  client: DynamoDBDocumentClient;
  tableName: string;
  /** Deterministic clock for contract tests. Hosts must keep clocks synchronized. */
  now?: () => number;
  pageSize?: number;
}

/** How soon a full scan retries a message whose dead-letter target was missing. */
const DEAD_LETTER_RETRY_MS = 30000;

/**
 * Transactional v2 delivery state. No legacy hydration, local receipt map or
 * best-effort fallback. Every mutation is fenced by the active queue generation.
 */
export class DdbDeliveryStore implements DeliveryStore {
  private readonly client: DynamoDBDocumentClient;
  private readonly table: string;
  private readonly now: () => number;
  private readonly pageSize: number;
  private readonly deadLetterReports = new Map<string, number>();
  readonly subscriptions: DdbSubscriptions;

  constructor(options: DdbDeliveryStoreOptions) {
    this.client = options.client;
    this.table = options.tableName;
    this.now = options.now ?? Date.now;
    this.pageSize = boundedInteger(options.pageSize ?? 50, 1, 100, "pageSize");
    this.subscriptions = new DdbSubscriptions({
      client: this.client,
      table: this.table,
      now: this.now,
      get: <T>(key: Key, opts?: DeliveryWriteOptions) => this.get<T>(key, opts),
      current: (queue, opts) => this.current(queue, opts ?? {}),
      guard: (queue) => this.guard(queue),
      transact: (writes, opts) => this.transact(writes, opts),
    });
  }

  private async get<T>(
    key: Key,
    options: DeliveryWriteOptions = {},
  ): Promise<T | null> {
    options.signal?.throwIfAborted();
    const result = await this.client.send(
      new GetCommand({ TableName: this.table, Key: key, ConsistentRead: true }),
      { abortSignal: options.signal },
    );
    return (result.Item as T | undefined) ?? null;
  }

  private guard(queue: DeliveryQueue): Write {
    return {
      ConditionCheck: {
        TableName: this.table,
        Key: pointerKey(queue.name),
        ConditionExpression:
          "generation = :generation AND schemaVersion = :version",
        ExpressionAttributeValues: {
          ":generation": queue.generation,
          ":version": 2,
        },
      },
    };
  }

  private scopeGuards(
    queue: DeliveryQueue,
    subscription?: SubscriptionHandle,
  ): Write[] {
    return [
      this.guard(queue),
      ...(subscription ? [this.subscriptions.guard(queue, subscription)] : []),
    ];
  }

  private async scopeActive(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle | undefined,
    options: DeliveryWriteOptions,
  ): Promise<boolean> {
    if (
      (await this.getQueue(queue.name, options))?.generation !==
      queue.generation
    )
      return false;
    return (
      !subscription ||
      (
        await this.get<SubscriptionRow>(
          subscriptionKey(queue, subscription.id),
          options,
        )
      )?.generation === subscription.generation
    );
  }

  /** Only explicit conditional rejection means refusal. Outages remain failures. */
  private async transact(
    items: Write[],
    options: DeliveryWriteOptions = {},
  ): Promise<boolean> {
    const command = new TransactWriteCommand({
      TransactItems: items,
      ClientRequestToken: randomUUID(),
    });
    for (let retry = 0; ; retry++) {
      options.signal?.throwIfAborted();
      try {
        await this.client.send(command, { abortSignal: options.signal });
        return true;
      } catch (error) {
        const failure = error as {
          name?: string;
          CancellationReasons?: Array<{ Code?: string }>;
        };
        if (failure.name !== "TransactionCanceledException") throw error;
        const reasons =
          failure.CancellationReasons?.map((reason) => reason.Code).filter(
            (code) => code && code !== "None",
          ) ?? [];
        if (
          reasons.includes("ConditionalCheckFailed") &&
          reasons.every(
            (code) =>
              code === "ConditionalCheckFailed" ||
              code === "TransactionConflict",
          )
        )
          return false;
        if (
          reasons.length === 0 ||
          reasons.some((code) => code !== "TransactionConflict") ||
          retry >= 7
        )
          throw error;
        await sleep(
          Math.min(100, 2 ** retry * 5) + Math.random() * 10,
          undefined,
          { signal: options.signal },
        );
      }
    }
  }

  async getQueue(
    name: string,
    options: DeliveryWriteOptions = {},
  ): Promise<DeliveryQueue | null> {
    const row = await this.get<QueueRow>(pointerKey(name), options);
    if (!row) return null;
    if (row.schemaVersion !== 2)
      throw new DeliveryStoreError(
        "CorruptState",
        "Unsupported delivery schema version",
      );
    return publicQueue(row);
  }

  async listQueues(
    prefix?: string,
    options: DeliveryWriteOptions = {},
  ): Promise<DeliveryQueue[]> {
    const queues: DeliveryQueue[] = [];
    let cursor: Key | undefined;
    do {
      options.signal?.throwIfAborted();
      const result = await this.client.send(
        new QueryCommand({
          TableName: this.table,
          ConsistentRead: true,
          KeyConditionExpression: prefix
            ? "pk = :pk AND begins_with(sk, :prefix)"
            : "pk = :pk",
          ExpressionAttributeValues: {
            ":pk": directory,
            ...(prefix ? { ":prefix": prefix } : {}),
          },
          ExclusiveStartKey: cursor,
          Limit: 100,
        }),
        { abortSignal: options.signal },
      );
      queues.push(
        ...(result.Items ?? []).map((row) => publicQueue(row as QueueRow)),
      );
      cursor = result.LastEvaluatedKey as Key | undefined;
    } while (cursor);
    return queues;
  }

  async inspect(
    queue: DeliveryQueue,
    options: DeliveryWriteOptions = {},
  ): Promise<{ ready: number; inFlight: number; delayed: number }> {
    await this.current(queue, options);
    const counts = { ready: 0, inFlight: 0, delayed: 0 };
    let cursor: Key | undefined;
    const now = this.now();
    do {
      options.signal?.throwIfAborted();
      const result = await this.client.send(
        new QueryCommand({
          TableName: this.table,
          ConsistentRead: true,
          KeyConditionExpression: "pk = :pk AND begins_with(sk, :prefix)",
          ExpressionAttributeValues: {
            ":pk": partition(queue),
            ":prefix": "d#default#",
          },
          ProjectionExpression: "expiresAt, eligibleAt, leaseUntil",
          ExclusiveStartKey: cursor,
          Limit: 100,
        }),
        { abortSignal: options.signal },
      );
      for (const item of result.Items ?? []) {
        if (item.expiresAt <= now) continue;
        if (item.leaseUntil > now) counts.inFlight++;
        else if (item.eligibleAt > now) counts.delayed++;
        else counts.ready++;
      }
      cursor = result.LastEvaluatedKey as Key | undefined;
    } while (cursor);
    await this.current(queue, options);
    return counts;
  }

  async ensureQueue(
    name: string,
    configuration: Parameters<DeliveryStore["ensureQueue"]>[1] = {},
    options: DeliveryWriteOptions = {},
  ): ReturnType<DeliveryStore["ensureQueue"]> {
    const config = deliveryConfiguration(name, configuration);
    const existing = await this.getQueue(name, options);
    if (existing)
      return {
        queue: existing,
        created: false,
        conflicts: configurationConflicts(
          existing.configuration,
          configuration,
        ),
      };
    const policyGuards: Write[] = [];
    const visited = new Set([name]);
    let policy = config.redrive_policy;
    while (policy) {
      const targetName = deadLetterTarget(policy.dead_letter_target_arn);
      if (visited.has(targetName) || visited.size > 32)
        throw new DeliveryStoreError(
          "InvalidParameterValue",
          "Dead-letter policies must be acyclic and contain at most 32 destinations",
        );
      visited.add(targetName);
      const target = await this.getQueue(targetName, options);
      if (!target)
        throw new DeliveryStoreError(
          "InvalidParameterValue",
          "Dead-letter target queue does not exist",
        );
      if (target.configuration.fifo_queue !== config.fifo_queue)
        throw new DeliveryStoreError(
          "InvalidParameterValue",
          "Dead-letter target must use the same FIFO mode as its source",
        );
      policyGuards.push(this.guard(target));
      policy = target.configuration.redrive_policy;
    }
    const row: QueueRow = {
      ...pointerKey(name),
      name,
      generation: randomUUID(),
      configuration: config,
      schemaVersion: 2,
      nextSequence: 0,
    };
    if (
      await this.transact(
        [
          ...policyGuards,
          {
            Put: {
              TableName: this.table,
              Item: row,
              ConditionExpression: "attribute_not_exists(pk)",
            },
          },
        ],
        options,
      )
    ) {
      return { queue: publicQueue(row), created: true, conflicts: [] };
    }
    const current = await this.getQueue(name, options);
    if (!current)
      throw new DeliveryStoreError(
        "Contention",
        "Queue changed during ensure; retry the operation",
      );
    return {
      queue: current,
      created: false,
      conflicts: configurationConflicts(current.configuration, configuration),
    };
  }

  async deleteQueue(
    queue: DeliveryQueue,
    options: DeliveryWriteOptions = {},
  ): Promise<boolean> {
    // Physical cleanup is separate (cleanupDeletedQueue). Removing the pointer immediately fences all
    // receipts/attempts; a recreated name uses a new partition and generation.
    return this.transact(
      [
        {
          Delete: {
            TableName: this.table,
            Key: pointerKey(queue.name),
            ConditionExpression: "generation = :generation",
            ExpressionAttributeValues: { ":generation": queue.generation },
          },
        },
      ],
      options,
    );
  }

  /** Every write is fenced by the pointer, so nothing can join the partition once it is gone. */
  async cleanupDeletedQueue(
    queue: DeliveryQueue,
    options: DeliveryWriteOptions = {},
  ): Promise<number> {
    const active = await this.get<QueueRow>(pointerKey(queue.name), options);
    if (active?.generation === queue.generation)
      throw new DeliveryStoreError(
        "InvalidParameterValue",
        "Queue generation is still active",
      );
    let removed = 0;
    let cursor: Key | undefined;
    do {
      options.signal?.throwIfAborted();
      const result = await this.client.send(
        new QueryCommand({
          TableName: this.table,
          ConsistentRead: true,
          KeyConditionExpression: "pk = :pk",
          ExpressionAttributeValues: { ":pk": partition(queue) },
          ProjectionExpression: "pk, sk",
          ExclusiveStartKey: cursor,
          Limit: 25,
        }),
        { abortSignal: options.signal },
      );
      const keys = (result.Items ?? []) as Key[];
      if (keys.length)
        await this.transact(
          keys.map(({ pk, sk }) => ({
            Delete: { TableName: this.table, Key: { pk, sk } },
          })),
          options,
        );
      removed += keys.length;
      cursor = result.LastEvaluatedKey as Key | undefined;
    } while (cursor);
    return removed;
  }

  private async current(
    queue: DeliveryQueue,
    options: DeliveryWriteOptions,
  ): Promise<QueueRow> {
    const row = await this.get<QueueRow>(pointerKey(queue.name), options);
    if (
      !row ||
      row.generation !== queue.generation ||
      row.schemaVersion !== 2
    ) {
      throw new DeliveryStoreError(
        "StaleQueue",
        "Queue generation is no longer active",
      );
    }
    return row;
  }

  /** Build one acceptance transaction; FIFO dedup never reserves ahead of a body. */
  private async prepareEnqueue(
    current: QueueRow,
    message: EnqueueDelivery,
    messageId: string,
    deduplicate = true,
    /** Imported records keep their own times; nothing is derived from today's clock. */
    timing?: { sentAt: number; eligibleAt: number; expiresAt: number },
  ): Promise<{
    writes: Write[];
    accepted: AcceptedDelivery;
    duplicate: boolean;
  }> {
    // Queue handles identify an incarnation; persisted policy remains authoritative.
    const queue = publicQueue(current);
    const config = current.configuration;
    const delay = boundedInteger(
      message.delaySeconds ?? config.delay_seconds,
      0,
      900,
      "delaySeconds",
    );
    const size =
      Buffer.byteLength(message.body) +
      Buffer.byteLength(JSON.stringify(message.attributes ?? {}));
    // Broker metadata does not consume the producer's size allowance. In
    // particular, adding DLQ provenance must not make an accepted body too large
    // for an identically configured destination.
    if (size > config.max_message_size_bytes)
      throw new DeliveryStoreError(
        "InvalidParameterValue",
        "Message exceeds max size",
      );
    let dedupId = message.dedupId;
    if (config.fifo_queue) {
      if (
        !message.groupId ||
        message.groupId.length > 128 ||
        (dedupId !== undefined && (!dedupId || dedupId.length > 128))
      )
        throw new DeliveryStoreError(
          "InvalidParameterValue",
          "FIFO group and deduplication IDs must contain 1 to 128 characters",
        );
      dedupId ??= config.content_based_deduplication
        ? createHash("sha256").update(message.body).digest("hex")
        : undefined;
      if (!dedupId)
        throw new DeliveryStoreError(
          "InvalidParameterValue",
          "message_deduplication_id is required for this FIFO queue",
        );
    } else if (message.groupId !== undefined || dedupId !== undefined) {
      throw new DeliveryStoreError(
        "InvalidParameterValue",
        "Message group and deduplication IDs require a FIFO queue",
      );
    }
    const now = this.now();
    const reservation =
      dedupId && deduplicate
        ? dedupKey(queue, message.groupId!, dedupId)
        : undefined;
    if (reservation) {
      const existing = await this.get<DedupRow>(reservation, message);
      if (existing && existing.expiresAt > this.now())
        return { writes: [], accepted: existing.accepted, duplicate: true };
    }
    const sequence = current.nextSequence + 1;
    if (!Number.isSafeInteger(sequence))
      throw new DeliveryStoreError("CorruptState", "Queue sequence exhausted");
    const md5 = createHash("md5").update(message.body).digest("hex");
    const accepted = { messageId, md5, sequence: String(sequence) };
    const expiresAt =
      timing?.expiresAt ?? now + config.message_retention_period_seconds * 1000;
    const eligibleAt = timing?.eligibleAt ?? now + delay * 1000;
    const append: AppendRow & { ttl: number } = {
      ...appendKey(queue, sequence),
      messageId,
      sequence,
      body: message.body,
      md5,
      attributes: message.attributes ?? {},
      systemAttributes: message.systemAttributes ?? {},
      groupId: message.groupId,
      dedupId,
      sentAt: timing?.sentAt ?? now,
      eligibleAt,
      expiresAt,
      ttl: Math.ceil(expiresAt / 1000) + 86400,
    };
    const delivery: DeliveryRow = {
      ...deliveryKey(queue, sequence),
      sequence,
      messageId,
      eligibleAt,
      expiresAt,
      receiveCount: 0,
      groupId: message.groupId,
      ...deliveryTtl(message.groupId, expiresAt),
    };
    const writes: Write[] = [
      {
        Update: {
          TableName: this.table,
          Key: pointerKey(queue.name),
          UpdateExpression: "SET nextSequence = :next",
          ConditionExpression:
            "generation = :generation AND nextSequence = :previous",
          ExpressionAttributeValues: {
            ":generation": queue.generation,
            ":previous": current.nextSequence,
            ":next": sequence,
          },
        },
      },
      {
        Put: {
          TableName: this.table,
          Item: append,
          ConditionExpression: "attribute_not_exists(pk)",
        },
      },
      {
        Put: {
          TableName: this.table,
          Item: delivery,
          ConditionExpression: "attribute_not_exists(pk)",
        },
      },
    ];
    if (reservation)
      writes.push({
        Put: {
          TableName: this.table,
          Item: {
            ...reservation,
            accepted,
            expiresAt: now + 300000,
            ttl: Math.ceil(now / 1000) + 300 + 86400,
          },
          ConditionExpression: "attribute_not_exists(pk) OR expiresAt <= :now",
          ExpressionAttributeValues: { ":now": now },
        },
      });
    if (message.groupId) {
      const group = await this.get<GroupRow>(
        groupKey(queue, message.groupId),
        message,
      );
      writes.push(
        ...appendGroupWrites(
          this.table,
          queue,
          message.groupId,
          sequence,
          group,
        ),
      );
    }
    return { writes, accepted, duplicate: false };
  }

  async enqueue(
    queue: DeliveryQueue,
    message: EnqueueDelivery,
  ): ReturnType<DeliveryStore["enqueue"]> {
    const messageId = randomUUID();
    for (let retry = 0; retry < 16; retry++) {
      const current = await this.current(queue, message);
      const prepared = await this.prepareEnqueue(current, message, messageId);
      if (prepared.duplicate || (await this.transact(prepared.writes, message)))
        return prepared.accepted;
    }
    throw new DeliveryStoreError(
      "Contention",
      "Queue enqueue contention; retry the operation",
    );
  }

  /**
   * Accept one message carried over from another store under its original id
   * and times. The ledger row commits with the enqueue, so a rerun skips what
   * an earlier run accepted and never enqueues a message twice. FIFO
   * deduplication is not consulted: the source already deduplicated it.
   */
  async importMessage(
    queue: DeliveryQueue,
    message: ImportDelivery,
  ): Promise<"imported" | "already-imported"> {
    const ledger = importKey(queue, message.sourceId);
    for (let retry = 0; retry < 16; retry++) {
      const current = await this.current(queue, message);
      if (await this.get<ImportRow>(ledger, message)) return "already-imported";
      const prepared = await this.prepareEnqueue(
        current,
        { ...message, delaySeconds: 0 },
        message.sourceId,
        false,
        message,
      );
      const row: ImportRow = {
        ...ledger,
        sourceId: message.sourceId,
        sequence: Number(prepared.accepted.sequence),
        importedAt: this.now(),
      };
      const accepted = await this.transact(
        [
          ...prepared.writes,
          {
            Put: {
              TableName: this.table,
              Item: row,
              ConditionExpression: "attribute_not_exists(pk)",
            },
          },
        ],
        message,
      );
      if (accepted) return "imported";
    }
    throw new DeliveryStoreError(
      "Contention",
      "Queue import contention; retry the operation",
    );
  }

  /** Removal and FIFO progression are inseparable, including retention cleanup. */
  private unlinkWrites(
    queue: DeliveryQueue,
    delivery: DeliveryRow,
    condition: string,
    values: Record<string, unknown>,
  ): Write[] {
    const writes: Write[] = [
      {
        Delete: {
          TableName: this.table,
          Key: { pk: delivery.pk, sk: delivery.sk },
          ConditionExpression: condition,
          ExpressionAttributeValues: values,
        },
      },
    ];
    if (delivery.groupId)
      writes.push(removeHeadWrite(this.table, queue, delivery));
    if (delivery.receipt)
      writes.push({
        Delete: {
          TableName: this.table,
          Key: receiptKey(queue, delivery.receipt),
        },
      });
    return writes;
  }

  private async deadLetter(
    queue: DeliveryQueue,
    observed: DeliveryRow,
    options: DeliveryWriteOptions,
  ): Promise<void> {
    const messageId = randomUUID();
    for (let retry = 0; retry < 16; retry++) {
      const source = await this.current(queue, options);
      if (observed.subscription)
        await this.subscriptions.current(queue, observed.subscription, options);
      const policy = source.configuration.redrive_policy;
      if (!policy) return;
      const delivery = await this.get<DeliveryRow>(
        { pk: observed.pk, sk: observed.sk },
        options,
      );
      const now = this.now();
      if (
        !delivery ||
        delivery.expiresAt <= now ||
        delivery.eligibleAt > now ||
        (delivery.leaseUntil ?? 0) > now ||
        delivery.receiveCount < policy.max_receive_count
      )
        return;
      if (delivery.groupId) {
        const group = await this.get<GroupRow>(
          groupKey(queue, delivery.groupId, delivery.subscription),
          options,
        );
        if (group?.head !== delivery.sequence) return;
      }
      const append = await this.get<AppendRow>(
        appendKey(queue, delivery.sequence),
        options,
      );
      if (!append || append.messageId !== delivery.messageId)
        throw new DeliveryStoreError(
          "CorruptState",
          "Dead-letter source body is missing or inconsistent",
        );
      const targetName = deadLetterTarget(policy.dead_letter_target_arn);
      const target = await this.getQueue(targetName, options);
      if (
        !target ||
        target.configuration.fifo_queue !== source.configuration.fifo_queue
      )
        throw new DeliveryStoreError(
          "DeadLetterUnavailable",
          "Dead-letter target is unavailable or incompatible; source retained",
        );
      const targetRow = await this.current(target, options);
      const transferId = createHash("sha256")
        .update(
          JSON.stringify([
            queue.generation,
            scopeName(delivery.subscription),
            delivery.sequence,
          ]),
        )
        .digest("hex");
      const prepared = await this.prepareEnqueue(
        targetRow,
        {
          ...options,
          body: append.body,
          attributes: append.attributes,
          delaySeconds: 0,
          groupId: append.groupId,
          dedupId: append.groupId ? transferId : undefined,
          systemAttributes: {
            ...append.systemAttributes,
            DeadLetterSourceQueue: queue.name,
            DeadLetterSourceMessageId: append.messageId,
            ...(delivery.subscription
              ? {
                  DeadLetterSubscriptionId: delivery.subscription.id,
                  DeadLetterSubscriptionGeneration:
                    delivery.subscription.generation,
                }
              : {}),
            DeadLetterReceiveCount: String(delivery.receiveCount),
            OriginalSentTimestamp: String(append.sentAt),
            ...(append.dedupId
              ? { OriginalMessageDeduplicationId: append.dedupId }
              : {}),
          },
        },
        messageId,
        false,
      );
      // Internal transfer identity is independent of producer deduplication: a
      // producer's reservation must never suppress retention of a poison body.
      const transferNow = this.now();
      if (delivery.expiresAt <= transferNow) return;
      const writes = [
        ...this.scopeGuards(queue, delivery.subscription),
        ...prepared.writes,
        ...this.unlinkWrites(
          queue,
          delivery,
          "messageId = :id AND receiveCount = :count AND eligibleAt <= :now AND expiresAt > :now AND (attribute_not_exists(leaseUntil) OR leaseUntil <= :now)",
          {
            ":id": delivery.messageId,
            ":count": delivery.receiveCount,
            ":now": transferNow,
          },
        ),
        {
          Put: {
            TableName: this.table,
            Item: {
              pk: partition(target),
              sk: `t#${transferId}`,
              sourceGeneration: queue.generation,
              sourceSequence: delivery.sequence,
              accepted: prepared.accepted,
              ttl:
                Math.ceil(now / 1000) +
                target.configuration.message_retention_period_seconds +
                86400,
            },
            ConditionExpression: "attribute_not_exists(pk)",
          },
        },
      ];
      if (await this.transact(writes, options)) return;
    }
    throw new DeliveryStoreError(
      "Contention",
      "Dead-letter transfer contention; source retained, retry the operation",
    );
  }

  /**
   * Each message is leased in its own transaction. A failure further down the
   * scan must not discard leases already committed: return those, and let the
   * next receive start at the row that failed.
   */
  async receive(
    queue: DeliveryQueue,
    options: ReceiveDelivery = {},
  ): Promise<DeliveryPage> {
    const progress: DeliveryPage = { messages: [] };
    try {
      progress.cursor = await this.scan(queue, options, progress);
    } catch (error) {
      if (!progress.messages.length) throw error;
      logger.warn(
        { err: error, queue: queue.name, leased: progress.messages.length },
        "Receive stopped early; returning the messages already leased",
      );
    }
    return progress;
  }

  /** Fills `progress` as it goes; resolves to the cursor to resume from, if any. */
  private async scan(
    queue: DeliveryQueue,
    options: ReceiveDelivery,
    progress: DeliveryPage,
  ): Promise<string | undefined> {
    const { messages } = progress;
    const revisit = (at: number) => {
      progress.revisitAt = Math.min(progress.revisitAt ?? at, at);
    };
    const current = await this.current(queue, options);
    const subscription = options.subscription;
    if (subscription !== undefined) subscriptionHandle(subscription);
    const prefix = deliveryPrefix(subscription);
    const max = boundedInteger(options.maxMessages ?? 1, 1, 10, "maxMessages");
    const pages = boundedInteger(options.maxPages ?? 16, 1, 100, "maxPages");
    const visibility = boundedInteger(
      options.visibilitySeconds ??
        current.configuration.visibility_timeout_seconds,
      0,
      43200,
      "visibilitySeconds",
    );
    if (
      options.cursor !== undefined &&
      (!options.cursor.startsWith(prefix) ||
        !/^\d{16}$/.test(options.cursor.slice(prefix.length)))
    )
      throw new DeliveryStoreError(
        "InvalidParameterValue",
        "Invalid delivery cursor",
      );
    if (subscription !== undefined)
      await this.subscriptions.expand(queue, subscription, options);
    let cursor: Key | undefined = options.cursor
      ? { pk: partition(queue), sk: options.cursor }
      : undefined;
    let handled = options.cursor;
    for (let page = 0; page < pages; page++) {
      options.signal?.throwIfAborted();
      const result = await this.client.send(
        new QueryCommand({
          TableName: this.table,
          ConsistentRead: true,
          KeyConditionExpression: "pk = :pk AND begins_with(sk, :prefix)",
          ExpressionAttributeValues: {
            ":pk": partition(queue),
            ":prefix": prefix,
          },
          ExclusiveStartKey: cursor,
          Limit: this.pageSize,
        }),
        { abortSignal: options.signal },
      );
      for (const item of result.Items ?? []) {
        const delivery = item as DeliveryRow;
        progress.cursor = handled;
        handled = delivery.sk;
        let now = this.now();
        if (delivery.expiresAt <= now) {
          await this.transact(
            [
              ...this.scopeGuards(queue, subscription),
              ...this.unlinkWrites(queue, delivery, "expiresAt <= :now", {
                ":now": now,
              }),
            ],
            options,
          );
          continue;
        }
        const readyAt = Math.max(delivery.eligibleAt, delivery.leaseUntil ?? 0);
        if (readyAt > now) {
          revisit(readyAt);
          continue;
        }
        if (delivery.groupId) {
          const group = await this.get<GroupRow>(
            groupKey(queue, delivery.groupId, delivery.subscription),
            options,
          );
          if (group?.head !== delivery.sequence) continue;
        }
        if (
          current.configuration.redrive_policy &&
          delivery.receiveCount >=
            current.configuration.redrive_policy.max_receive_count
        ) {
          try {
            await this.deadLetter(queue, delivery, options);
          } catch (error) {
            if (
              !(error instanceof DeliveryStoreError) ||
              error.code !== "DeadLetterUnavailable"
            )
              throw error;
            // The source row is retained; the rest of the queue keeps flowing.
            this.reportDeadLetterUnavailable(queue, current.configuration.redrive_policy);
            revisit(now + DEAD_LETTER_RETRY_MS);
          }
          continue;
        }
        const append = await this.get<AppendRow>(
          appendKey(queue, delivery.sequence),
          options,
        );
        if (!append || append.messageId !== delivery.messageId) {
          // Cleanup of a queue deleted meanwhile also removes bodies.
          await this.current(queue, options);
          throw new DeliveryStoreError(
            "CorruptState",
            "Delivery body is missing or inconsistent",
          );
        }
        now = this.now();
        if (delivery.expiresAt <= now) continue;
        const receipt = randomUUID();
        const firstReceivedAt = delivery.firstReceivedAt ?? now;
        const leaseUntil = Math.min(
          now + visibility * 1000,
          delivery.expiresAt,
        );
        const writes: Write[] = [
          ...this.scopeGuards(queue, subscription),
          {
            Update: {
              TableName: this.table,
              Key: { pk: delivery.pk, sk: delivery.sk },
              UpdateExpression:
                "SET receiveCount = :next, receipt = :receipt, leaseUntil = :lease, firstReceivedAt = :first",
              ConditionExpression:
                "messageId = :id AND receiveCount = :previous AND eligibleAt <= :now AND expiresAt > :now AND (attribute_not_exists(leaseUntil) OR leaseUntil <= :now)",
              ExpressionAttributeValues: {
                ":id": delivery.messageId,
                ":next": delivery.receiveCount + 1,
                ":previous": delivery.receiveCount,
                ":receipt": receipt,
                ":lease": leaseUntil,
                ":first": firstReceivedAt,
                ":now": now,
              },
            },
          },
          {
            Put: {
              TableName: this.table,
              Item: {
                ...receiptKey(queue, receipt),
                deliverySk: delivery.sk,
                receipt,
                ttl: Math.ceil(delivery.expiresAt / 1000) + 86400,
              },
              ConditionExpression: "attribute_not_exists(pk)",
            },
          },
        ];
        if (delivery.groupId)
          writes.push(headGuard(this.table, queue, delivery));
        if (delivery.receipt)
          writes.push({
            Delete: {
              TableName: this.table,
              Key: receiptKey(queue, delivery.receipt),
            },
          });
        const claimed = await this.transact(writes, options);
        // The floor lets a reader that hides nothing still advance.
        revisit(Math.max(leaseUntil, now + 1000));
        if (claimed) {
          messages.push({
            message_id: append.messageId,
            body: append.body,
            md5_of_body: append.md5,
            attributes: append.attributes,
            system_attributes: {
              ...append.systemAttributes,
              SentTimestamp: String(append.sentAt),
              ApproximateReceiveCount: String(delivery.receiveCount + 1),
              ApproximateFirstReceiveTimestamp: String(firstReceivedAt),
            },
            ...(append.groupId
              ? {
                  message_group_id: append.groupId,
                  message_deduplication_id: append.dedupId,
                }
              : {}),
            receipt_handle: receipt,
            sent_timestamp: new Date(append.sentAt).toISOString(),
            first_receive_timestamp: new Date(firstReceivedAt).toISOString(),
            approximate_receive_count: delivery.receiveCount + 1,
            sequence_number: String(delivery.sequence),
          });
          if (messages.length === max) return delivery.sk;
        }
      }
      cursor = result.LastEvaluatedKey as Key | undefined;
      progress.cursor = cursor?.sk;
      if (!cursor) return undefined;
    }
    return cursor?.sk;
  }

  /** Receives repeat many times a second; one line a minute per queue is enough. */
  private reportDeadLetterUnavailable(
    queue: DeliveryQueue,
    policy: { dead_letter_target_arn: string },
  ): void {
    const now = this.now();
    if (now - (this.deadLetterReports.get(queue.name) ?? -Infinity) < 60000)
      return;
    if (this.deadLetterReports.size >= 1024) this.deadLetterReports.clear();
    this.deadLetterReports.set(queue.name, now);
    logger.error(
      { queue: queue.name, target: policy.dead_letter_target_arn },
      "Dead-letter target is unavailable or incompatible; exhausted messages stay in the source queue until they expire",
    );
  }

  /**
   * As in SQS, a standard queue accepts a late acknowledgement as long as nobody
   * received the message again (the receipt still matches); a FIFO queue refuses
   * once the visibility timeout has passed.
   */
  async acknowledge(
    queue: DeliveryQueue,
    receipt: string,
    options: DeliveryWriteOptions = {},
  ): Promise<boolean> {
    const index = await this.get<ReceiptRow>(
      receiptKey(queue, receipt),
      options,
    );
    if (!index) return false;
    for (let retry = 0; retry < 16; retry++) {
      const delivery = await this.get<DeliveryRow>(
        { pk: partition(queue), sk: index.deliverySk },
        options,
      );
      const now = this.now();
      if (
        !delivery ||
        delivery.receipt !== receipt ||
        (delivery.groupId && (delivery.leaseUntil ?? 0) <= now) ||
        delivery.expiresAt <= now
      )
        return false;
      if (
        await this.transact(
          [
            ...this.scopeGuards(queue, delivery.subscription),
            ...this.unlinkWrites(
              queue,
              delivery,
              `receipt = :receipt AND expiresAt > :now${delivery.groupId ? " AND leaseUntil > :now" : ""}`,
              { ":receipt": receipt, ":now": now },
            ),
          ],
          options,
        )
      )
        return true;
      // A concurrent enqueue may have linked the last head. Read its new link;
      // a stale receipt/generation still cannot authorize the removal.
      if (!(await this.scopeActive(queue, delivery.subscription, options)))
        return false;
    }
    throw new DeliveryStoreError(
      "Contention",
      "Queue acknowledgement contention; retry the operation",
    );
  }

  /**
   * Extends the lease and keeps the receipt, so a consumer may acknowledge with
   * the handle it received the message with. A later receive issues a new one.
   */
  async renew(
    queue: DeliveryQueue,
    receipt: string,
    visibilitySeconds: number,
    options: DeliveryWriteOptions = {},
  ): Promise<string | null> {
    boundedInteger(visibilitySeconds, 0, 43200, "visibilitySeconds");
    const index = await this.get<ReceiptRow>(
      receiptKey(queue, receipt),
      options,
    );
    if (!index) return null;
    const delivery = await this.get<DeliveryRow>(
      { pk: partition(queue), sk: index.deliverySk },
      options,
    );
    if (!delivery) return null;
    const now = this.now();
    const committed = await this.transact(
      [
        ...this.scopeGuards(queue, delivery.subscription),
        {
          Update: {
            TableName: this.table,
            Key: { pk: partition(queue), sk: index.deliverySk },
            UpdateExpression: "SET leaseUntil = :lease",
            ConditionExpression:
              "receipt = :receipt AND leaseUntil > :now AND expiresAt > :now",
            ExpressionAttributeValues: {
              ":receipt": receipt,
              ":now": now,
              ":lease": Math.min(
                now + visibilitySeconds * 1000,
                delivery.expiresAt,
              ),
            },
          },
        },
      ],
      options,
    );
    return committed ? receipt : null;
  }
}

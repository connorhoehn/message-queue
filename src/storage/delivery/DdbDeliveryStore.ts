import { createHash, randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import {
  GetCommand,
  QueryCommand,
  TransactWriteCommand,
  type DynamoDBDocumentClient,
  type TransactWriteCommandInput,
} from "@aws-sdk/lib-dynamodb";
import type { Message } from "../../client/types.cjs";
import {
  DeliveryStoreError,
  type DeliveryStore,
  type DeliveryQueue,
  type DeliveryWriteOptions,
  type EnqueueDelivery,
  type ReceiveDelivery,
  type DeliveryPage,
} from "./DeliveryStore.js";
import {
  boundedInteger,
  configurationConflicts,
  deliveryConfiguration,
} from "./configuration.js";

type Key = { pk: string; sk: string };
type Write = NonNullable<TransactWriteCommandInput["TransactItems"]>[number];
interface QueueRow extends DeliveryQueue, Key {
  schemaVersion: 2;
  nextSequence: number;
}
interface DeliveryRow extends Key {
  sequence: number;
  messageId: string;
  eligibleAt: number;
  expiresAt: number;
  receiveCount: number;
  receipt?: string;
  leaseUntil?: number;
  firstReceivedAt?: number;
}
interface AppendRow extends Key {
  messageId: string;
  sequence: number;
  body: string;
  md5: string;
  attributes: Record<string, string>;
  systemAttributes: Record<string, string>;
  sentAt: number;
  expiresAt: number;
}
interface ReceiptRow extends Key {
  deliverySk: string;
  receipt: string;
}

const directory = "v2#queues";
const sequenceKey = (sequence: number) => String(sequence).padStart(16, "0");
const partition = (queue: DeliveryQueue) =>
  `v2#queue#${queue.name}#${queue.generation}`;
const pointerKey = (name: string): Key => ({ pk: directory, sk: name });
const deliveryKey = (queue: DeliveryQueue, sequence: number): Key => ({
  pk: partition(queue),
  sk: `d#default#${sequenceKey(sequence)}`,
});
const appendKey = (queue: DeliveryQueue, sequence: number): Key => ({
  pk: partition(queue),
  sk: `a#${sequenceKey(sequence)}`,
});
const receiptKey = (queue: DeliveryQueue, receipt: string): Key => ({
  pk: partition(queue),
  sk: `r#${receipt}`,
});
const publicQueue = (row: QueueRow): DeliveryQueue => ({
  name: row.name,
  generation: row.generation,
  configuration: row.configuration,
});

export interface DdbDeliveryStoreOptions {
  /** Connection/table lifecycle belongs to the host; this store never creates tables. */
  client: DynamoDBDocumentClient;
  tableName: string;
  /** Deterministic clock for contract tests. Hosts must keep clocks synchronized. */
  now?: () => number;
  pageSize?: number;
}

/**
 * Transactional v2 delivery state. No legacy hydration, local receipt map or
 * best-effort fallback. Every mutation is fenced by the active queue generation.
 */
export class DdbDeliveryStore implements DeliveryStore {
  private readonly client: DynamoDBDocumentClient;
  private readonly table: string;
  private readonly now: () => number;
  private readonly pageSize: number;

  constructor(options: DdbDeliveryStoreOptions) {
    this.client = options.client;
    this.table = options.tableName;
    this.now = options.now ?? Date.now;
    this.pageSize = boundedInteger(options.pageSize ?? 50, 1, 100, "pageSize");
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
    // Physical cleanup is separate. Removing the pointer immediately fences all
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

  async enqueue(
    queue: DeliveryQueue,
    message: EnqueueDelivery,
  ): ReturnType<DeliveryStore["enqueue"]> {
    const messageId = randomUUID();
    const md5 = createHash("md5").update(message.body).digest("hex");
    for (let retry = 0; retry < 16; retry++) {
      const current = await this.current(queue, message);
      const config = current.configuration;
      const delay = boundedInteger(
        message.delaySeconds ?? config.delay_seconds,
        0,
        900,
        "delaySeconds",
      );
      const size =
        Buffer.byteLength(message.body) +
        Buffer.byteLength(JSON.stringify(message.attributes ?? {})) +
        Buffer.byteLength(JSON.stringify(message.systemAttributes ?? {}));
      if (size > config.max_message_size_bytes)
        throw new DeliveryStoreError(
          "InvalidParameterValue",
          "Message exceeds max size",
        );
      const sequence = current.nextSequence + 1;
      if (!Number.isSafeInteger(sequence))
        throw new DeliveryStoreError(
          "CorruptState",
          "Queue sequence exhausted",
        );
      const now = this.now();
      const expiresAt = now + config.message_retention_period_seconds * 1000;
      const append: AppendRow & { ttl: number } = {
        ...appendKey(queue, sequence),
        messageId,
        sequence,
        body: message.body,
        md5,
        attributes: message.attributes ?? {},
        systemAttributes: message.systemAttributes ?? {},
        sentAt: now,
        expiresAt,
        ttl: Math.ceil(expiresAt / 1000) + 86400,
      };
      const delivery: DeliveryRow = {
        ...deliveryKey(queue, sequence),
        sequence,
        messageId,
        eligibleAt: now + delay * 1000,
        expiresAt,
        receiveCount: 0,
      };
      const committed = await this.transact(
        [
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
        ],
        message,
      );
      if (committed) return { messageId, md5, sequence: String(sequence) };
    }
    throw new DeliveryStoreError(
      "Contention",
      "Queue enqueue contention; retry the operation",
    );
  }

  async receive(
    queue: DeliveryQueue,
    options: ReceiveDelivery = {},
  ): Promise<DeliveryPage> {
    const current = await this.current(queue, options);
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
      !/^d#default#\d{16}$/.test(options.cursor)
    )
      throw new DeliveryStoreError(
        "InvalidParameterValue",
        "Invalid delivery cursor",
      );
    let cursor: Key | undefined = options.cursor
      ? { pk: partition(queue), sk: options.cursor }
      : undefined;
    const messages: Message[] = [];
    for (let page = 0; page < pages; page++) {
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
          ExclusiveStartKey: cursor,
          Limit: this.pageSize,
        }),
        { abortSignal: options.signal },
      );
      for (const item of result.Items ?? []) {
        const delivery = item as DeliveryRow;
        let now = this.now();
        if (delivery.expiresAt <= now) {
          await this.transact(
            [
              this.guard(queue),
              {
                Delete: {
                  TableName: this.table,
                  Key: { pk: delivery.pk, sk: delivery.sk },
                  ConditionExpression: "expiresAt <= :now",
                  ExpressionAttributeValues: { ":now": now },
                },
              },
            ],
            options,
          );
          continue;
        }
        if (delivery.eligibleAt > now || (delivery.leaseUntil ?? 0) > now)
          continue;
        const append = await this.get<AppendRow>(
          appendKey(queue, delivery.sequence),
          options,
        );
        if (!append || append.messageId !== delivery.messageId)
          throw new DeliveryStoreError(
            "CorruptState",
            "Delivery body is missing or inconsistent",
          );
        now = this.now();
        if (delivery.expiresAt <= now) continue;
        const receipt = randomUUID();
        const firstReceivedAt = delivery.firstReceivedAt ?? now;
        const leaseUntil = Math.min(
          now + visibility * 1000,
          delivery.expiresAt,
        );
        const writes: Write[] = [
          this.guard(queue),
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
        if (delivery.receipt)
          writes.push({
            Delete: {
              TableName: this.table,
              Key: receiptKey(queue, delivery.receipt),
            },
          });
        if (await this.transact(writes, options)) {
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
            receipt_handle: receipt,
            sent_timestamp: new Date(append.sentAt).toISOString(),
            first_receive_timestamp: new Date(firstReceivedAt).toISOString(),
            approximate_receive_count: delivery.receiveCount + 1,
            sequence_number: String(delivery.sequence),
          });
          if (messages.length === max) return { messages, cursor: delivery.sk };
        }
      }
      cursor = result.LastEvaluatedKey as Key | undefined;
      if (!cursor) return { messages };
    }
    return { messages, cursor: cursor?.sk };
  }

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
    const now = this.now();
    return this.transact(
      [
        this.guard(queue),
        {
          Delete: {
            TableName: this.table,
            Key: { pk: partition(queue), sk: index.deliverySk },
            ConditionExpression:
              "receipt = :receipt AND leaseUntil > :now AND expiresAt > :now",
            ExpressionAttributeValues: { ":receipt": receipt, ":now": now },
          },
        },
        { Delete: { TableName: this.table, Key: receiptKey(queue, receipt) } },
      ],
      options,
    );
  }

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
    const nextReceipt = randomUUID();
    const committed = await this.transact(
      [
        this.guard(queue),
        {
          Update: {
            TableName: this.table,
            Key: { pk: partition(queue), sk: index.deliverySk },
            UpdateExpression: "SET receipt = :next, leaseUntil = :lease",
            ConditionExpression:
              "receipt = :receipt AND leaseUntil > :now AND expiresAt > :now",
            ExpressionAttributeValues: {
              ":receipt": receipt,
              ":next": nextReceipt,
              ":now": now,
              ":lease": Math.min(
                now + visibilitySeconds * 1000,
                delivery.expiresAt,
              ),
            },
          },
        },
        { Delete: { TableName: this.table, Key: receiptKey(queue, receipt) } },
        {
          Put: {
            TableName: this.table,
            Item: {
              ...receiptKey(queue, nextReceipt),
              deliverySk: index.deliverySk,
              receipt: nextReceipt,
              ttl: Math.ceil(delivery.expiresAt / 1000) + 86400,
            },
            ConditionExpression: "attribute_not_exists(pk)",
          },
        },
      ],
      options,
    );
    return committed ? nextReceipt : null;
  }
}

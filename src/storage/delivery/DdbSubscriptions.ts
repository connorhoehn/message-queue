import { randomUUID } from "node:crypto";
import {
  QueryCommand,
  type DynamoDBDocumentClient,
} from "@aws-sdk/lib-dynamodb";
import type {
  QueueSubscription,
  SubscriptionHandle,
  SubscriptionMember,
  SubscriptionHistoryOptions,
  SubscriptionHistoryPage,
} from "../../client/types.cjs";
import {
  DeliveryStoreError,
  type DeliveryQueue,
  type DeliveryWriteOptions,
} from "./DeliveryStore.js";
import type { SubscriptionStore } from "./SubscriptionStore.js";
import {
  subscriptionId,
  subscriptionHandle,
  memberHandle,
} from "./subscriptionValidation.js";
import { boundedInteger } from "./configuration.js";
import { appendGroupWrites, groupKey } from "./fifo.js";
import {
  partition,
  pointerKey,
  subscriptionKey,
  memberKey,
  deliveryKey,
  sequenceKey,
  publicSubscription,
  deliveryTtl,
  type Key,
  type Write,
  type QueueRow,
  type SubscriptionRow,
  type AppendRow,
  type DeliveryRow,
  type GroupRow,
} from "./records.js";

/** Shared authority port: there is only one transaction retry/error policy. */
export interface SubscriptionAuthority {
  client: DynamoDBDocumentClient;
  table: string;
  now(): number;
  get<T>(key: Key, options?: DeliveryWriteOptions): Promise<T | null>;
  current(
    queue: DeliveryQueue,
    options?: DeliveryWriteOptions,
  ): Promise<QueueRow>;
  guard(queue: DeliveryQueue): Write;
  transact(writes: Write[], options?: DeliveryWriteOptions): Promise<boolean>;
}

export class DdbSubscriptions implements SubscriptionStore {
  constructor(private readonly authority: SubscriptionAuthority) {}

  guard(queue: DeliveryQueue, subscription: SubscriptionHandle): Write {
    subscriptionHandle(subscription);
    return {
      ConditionCheck: {
        TableName: this.authority.table,
        Key: subscriptionKey(queue, subscription.id),
        ConditionExpression: "generation = :generation",
        ExpressionAttributeValues: { ":generation": subscription.generation },
      },
    };
  }

  async current(
    queue: DeliveryQueue,
    handle: SubscriptionHandle,
    options: DeliveryWriteOptions = {},
  ): Promise<SubscriptionRow> {
    subscriptionHandle(handle);
    const row = await this.authority.get<SubscriptionRow>(
      subscriptionKey(queue, handle.id),
      options,
    );
    if (!row || row.generation !== handle.generation)
      throw new DeliveryStoreError(
        "StaleSubscription",
        "Subscription was removed or replaced; acquire its current generation explicitly",
      );
    return row;
  }

  async get(
    queue: DeliveryQueue,
    id: string,
    options: DeliveryWriteOptions = {},
  ): Promise<QueueSubscription | null> {
    subscriptionId(id);
    await this.authority.current(queue, options);
    const row = await this.authority.get<SubscriptionRow>(
      subscriptionKey(queue, id),
      options,
    );
    return row ? publicSubscription(row) : null;
  }

  async ensure(
    queue: DeliveryQueue,
    id: string,
    startPosition: "earliest" | "latest",
    options: DeliveryWriteOptions = {},
  ): ReturnType<SubscriptionStore["ensure"]> {
    subscriptionId(id);
    if (startPosition !== "earliest" && startPosition !== "latest")
      throw new DeliveryStoreError(
        "InvalidParameterValue",
        "startPosition must be earliest or latest",
      );
    const a = this.authority;
    const generation = randomUUID();
    for (let retry = 0; retry < 16; retry++) {
      const current = await a.current(queue, options);
      const existing = await a.get<SubscriptionRow>(
        subscriptionKey(queue, id),
        options,
      );
      if (existing) {
        if (existing.startPosition !== startPosition)
          throw new DeliveryStoreError(
            "SubscriptionConflict",
            "Subscription start policy conflicts; existing progress was preserved",
          );
        return { subscription: publicSubscription(existing), created: false };
      }
      const cursor = startPosition === "latest" ? current.nextSequence : 0;
      const row: SubscriptionRow = {
        ...subscriptionKey(queue, id),
        id,
        generation,
        startPosition,
        cursor,
        committedOffset: cursor,
      };
      // Sequence guard establishes an atomic boundary for concurrent latest/send.
      const accepted = await a.transact(
        [
          {
            ConditionCheck: {
              TableName: a.table,
              Key: pointerKey(queue.name),
              ConditionExpression:
                "generation = :generation AND nextSequence = :sequence",
              ExpressionAttributeValues: {
                ":generation": queue.generation,
                ":sequence": current.nextSequence,
              },
            },
          },
          {
            Put: {
              TableName: a.table,
              Item: row,
              ConditionExpression: "attribute_not_exists(pk)",
            },
          },
        ],
        options,
      );
      if (accepted)
        return { subscription: publicSubscription(row), created: true };
    }
    throw new DeliveryStoreError(
      "Contention",
      "Subscription creation contention; retry the operation",
    );
  }

  async remove(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    options: DeliveryWriteOptions = {},
  ): Promise<boolean> {
    subscriptionHandle(subscription);
    const a = this.authority;
    return a.transact(
      [
        a.guard(queue),
        {
          Delete: {
            TableName: a.table,
            Key: subscriptionKey(queue, subscription.id),
            ConditionExpression: "generation = :generation",
            ExpressionAttributeValues: {
              ":generation": subscription.generation,
            },
          },
        },
      ],
      options,
    );
  }

  private async historyPage(
    queue: DeliveryQueue,
    after: number,
    upper: number,
    limit: number,
    options: DeliveryWriteOptions,
  ) {
    const a = this.authority;
    const result = await a.client.send(
      new QueryCommand({
        TableName: a.table,
        ConsistentRead: true,
        KeyConditionExpression: "pk = :pk AND sk BETWEEN :lower AND :upper",
        ExpressionAttributeValues: {
          ":pk": partition(queue),
          ":lower": `a#${sequenceKey(after + 1)}`,
          ":upper": `a#${sequenceKey(upper)}`,
        },
        Limit: limit,
        ProjectionExpression:
          "#sequence, messageId, eligibleAt, sentAt, expiresAt, groupId",
        ExpressionAttributeNames: { "#sequence": "sequence" },
      }),
      { abortSignal: options.signal },
    );
    const history = (result.Items ?? []) as Array<
      Pick<
        AppendRow,
        | "sequence"
        | "messageId"
        | "eligibleAt"
        | "sentAt"
        | "expiresAt"
        | "groupId"
      >
    >;
    const cursor = result.LastEvaluatedKey ? history.at(-1)?.sequence : upper;
    if (cursor === undefined || cursor <= after || cursor > upper)
      throw new DeliveryStoreError(
        "CorruptState",
        "Append discovery did not advance within the accepted interval",
      );
    return { history, cursor };
  }

  async inventoryHistory(
    queue: DeliveryQueue,
    options: SubscriptionHistoryOptions = {},
  ): Promise<SubscriptionHistoryPage> {
    const after = boundedInteger(
      options.cursor ?? 0,
      0,
      Number.MAX_SAFE_INTEGER,
      "cursor",
    );
    const limit = boundedInteger(options.maxItems ?? 100, 1, 100, "maxItems");
    const current = await this.authority.current(queue, options);
    if (
      options.queueGeneration !== undefined &&
      options.queueGeneration !== queue.generation
    )
      throw new DeliveryStoreError(
        "StaleQueue",
        "Inventory queue generation changed",
      );
    const upper = boundedInteger(
      options.throughSequence ?? current.nextSequence,
      after,
      current.nextSequence,
      "throughSequence",
    );
    const { history, cursor } =
      after === upper
        ? { history: [], cursor: after }
        : await this.historyPage(queue, after, upper, limit, options);
    const now = this.authority.now();
    const retained = history.filter((row) => row.expiresAt > now);
    await this.authority.current(queue, options);
    return {
      queueGeneration: queue.generation,
      throughSequence: upper,
      cursor,
      pending: cursor < upper,
      retained: retained.length,
      expired: history.length - retained.length,
      missingEligibilitySequences: retained
        .filter(
          (row) =>
            !Number.isSafeInteger(row.eligibleAt) ||
            row.eligibleAt! < row.sentAt,
        )
        .map((row) => row.sequence),
    };
  }

  /** One bounded page. Cursor progress and every delivery/FIFO link commit together. */
  async expand(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    options: DeliveryWriteOptions & { maxItems?: number } = {},
  ): ReturnType<SubscriptionStore["expand"]> {
    subscriptionHandle(subscription);
    const limit = boundedInteger(options.maxItems ?? 20, 1, 20, "maxItems");
    const a = this.authority;
    for (let retry = 0; retry < 16; retry++) {
      const queueRow = await a.current(queue, options);
      const row = await this.current(queue, subscription, options);
      const upper = queueRow.nextSequence;
      if (row.cursor >= upper)
        return { cursor: row.cursor, copied: 0, pending: false };
      const { history, cursor } = await this.historyPage(
        queue,
        row.cursor,
        upper,
        limit,
        options,
      );
      const now = a.now();
      const deliveries: DeliveryRow[] = [];
      for (const append of history) {
        if (append.expiresAt <= now) continue;
        if (
          !Number.isSafeInteger(append.eligibleAt) ||
          append.eligibleAt! < append.sentAt
        )
          throw new DeliveryStoreError(
            "LegacyHistory",
            "Retained history lacks accepted eligibility; inventory and explicitly migrate or start after that interval",
          );
        if (
          !Number.isSafeInteger(append.sequence) ||
          append.sequence <= row.cursor ||
          append.sequence > cursor
        )
          throw new DeliveryStoreError(
            "CorruptState",
            "Append sequence is inconsistent",
          );
        deliveries.push({
          ...deliveryKey(queue, append.sequence, subscription),
          subscription: {
            id: subscription.id,
            generation: subscription.generation,
          },
          sequence: append.sequence,
          messageId: append.messageId,
          eligibleAt: append.eligibleAt!,
          expiresAt: append.expiresAt,
          receiveCount: 0,
          groupId: append.groupId,
          ...deliveryTtl(append.groupId, append.expiresAt),
        });
      }
      const groups = new Map<string, DeliveryRow[]>();
      for (const delivery of deliveries)
        if (delivery.groupId) {
          const batch = groups.get(delivery.groupId) ?? [];
          batch.push(delivery);
          groups.set(delivery.groupId, batch);
        }
      const groupWrites: Write[] = [];
      for (const [id, batch] of groups) {
        for (let i = 0; i < batch.length - 1; i++)
          batch[i]!.nextSequence = batch[i + 1]!.sequence;
        const existing = await a.get<GroupRow>(
          groupKey(queue, id, subscription),
          options,
        );
        groupWrites.push(
          ...appendGroupWrites(
            a.table,
            queue,
            id,
            batch[0]!.sequence,
            existing,
            subscription,
            batch.at(-1)!.sequence,
          ),
        );
      }
      // At most 62 writes: queue + cursor + 20 deliveries + 2 per FIFO group.
      // Bodies are referenced, not duplicated, keeping expansion well below 4MB.
      const writes: Write[] = [
        a.guard(queue),
        {
          Update: {
            TableName: a.table,
            Key: subscriptionKey(queue, subscription.id),
            UpdateExpression: "SET #cursor = :next",
            ConditionExpression:
              "generation = :generation AND #cursor = :previous",
            ExpressionAttributeNames: { "#cursor": "cursor" },
            ExpressionAttributeValues: {
              ":generation": subscription.generation,
              ":previous": row.cursor,
              ":next": cursor,
            },
          },
        },
        ...deliveries.map((delivery) => ({
          Put: {
            TableName: a.table,
            Item: delivery,
            ConditionExpression: "attribute_not_exists(pk)",
          },
        })),
        ...groupWrites,
      ];
      if (await a.transact(writes, options))
        return { cursor, copied: deliveries.length, pending: cursor < upper };
    }
    throw new DeliveryStoreError(
      "Contention",
      "Subscription expansion contention; progress remains durable, retry the operation",
    );
  }

  private memberCondition(member: SubscriptionMember): {
    ConditionExpression: string;
    ExpressionAttributeValues: Record<string, unknown>;
  } {
    memberHandle(member);
    return {
      ConditionExpression: "#token = :token AND expiresAt > :now",
      ExpressionAttributeValues: {
        ":token": member.token,
        ":now": this.authority.now(),
      },
    };
  }

  async join(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    memberId: string,
    leaseSeconds = 30,
    options: DeliveryWriteOptions = {},
  ): Promise<SubscriptionMember> {
    subscriptionHandle(subscription);
    subscriptionId(memberId);
    boundedInteger(leaseSeconds, 1, 300, "leaseSeconds");
    const a = this.authority;
    const member = {
      id: memberId,
      token: randomUUID(),
      expiresAt: a.now() + leaseSeconds * 1000,
    };
    if (
      !(await a.transact(
        [
          a.guard(queue),
          this.guard(queue, subscription),
          {
            Put: {
              TableName: a.table,
              Item: {
                ...memberKey(queue, subscription, memberId),
                ...member,
                ttl: Math.ceil(member.expiresAt / 1000) + 86400,
              },
            },
          },
        ],
        options,
      ))
    )
      throw new DeliveryStoreError(
        "StaleSubscription",
        "Subscription or queue was removed or replaced",
      );
    return member;
  }

  async heartbeat(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    member: SubscriptionMember,
    leaseSeconds = 30,
    options: DeliveryWriteOptions = {},
  ): Promise<SubscriptionMember> {
    subscriptionHandle(subscription);
    memberHandle(member);
    boundedInteger(leaseSeconds, 1, 300, "leaseSeconds");
    const a = this.authority;
    const next = {
      id: member.id,
      token: member.token,
      expiresAt: a.now() + leaseSeconds * 1000,
    };
    const condition = this.memberCondition(member);
    if (
      !(await a.transact(
        [
          a.guard(queue),
          this.guard(queue, subscription),
          {
            Update: {
              TableName: a.table,
              Key: memberKey(queue, subscription, member.id),
              ...condition,
              ExpressionAttributeNames: { "#token": "token", "#ttl": "ttl" },
              UpdateExpression: "SET expiresAt = :expiry, #ttl = :ttl",
              ExpressionAttributeValues: {
                ...condition.ExpressionAttributeValues,
                ":expiry": next.expiresAt,
                ":ttl": Math.ceil(next.expiresAt / 1000) + 86400,
              },
            },
          },
        ],
        options,
      ))
    )
      throw new DeliveryStoreError(
        "StaleMember",
        "Member session expired, left or was replaced",
      );
    return next;
  }

  async leave(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    member: SubscriptionMember,
    options: DeliveryWriteOptions = {},
  ): Promise<boolean> {
    subscriptionHandle(subscription);
    memberHandle(member);
    const a = this.authority;
    return a.transact(
      [
        a.guard(queue),
        this.guard(queue, subscription),
        {
          Delete: {
            TableName: a.table,
            Key: memberKey(queue, subscription, member.id),
            ...this.memberCondition(member),
            ExpressionAttributeNames: { "#token": "token" },
          },
        },
      ],
      options,
    );
  }

  async commitOffset(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    member: SubscriptionMember,
    offset: number,
    options: DeliveryWriteOptions = {},
  ): Promise<void> {
    subscriptionHandle(subscription);
    memberHandle(member);
    boundedInteger(offset, 0, Number.MAX_SAFE_INTEGER, "offset");
    const a = this.authority;
    const current = await this.current(queue, subscription, options);
    if (offset > current.cursor || offset < current.committedOffset)
      throw new DeliveryStoreError(
        "InvalidParameterValue",
        "Offset must advance monotonically within materialized history",
      );
    if (
      !(await a.transact(
        [
          a.guard(queue),
          {
            ConditionCheck: {
              TableName: a.table,
              Key: memberKey(queue, subscription, member.id),
              ...this.memberCondition(member),
              ExpressionAttributeNames: { "#token": "token" },
            },
          },
          {
            Update: {
              TableName: a.table,
              Key: subscriptionKey(queue, subscription.id),
              UpdateExpression: "SET committedOffset = :offset",
              ConditionExpression:
                "generation = :generation AND committedOffset <= :offset AND #cursor >= :offset",
              ExpressionAttributeNames: { "#cursor": "cursor" },
              ExpressionAttributeValues: {
                ":generation": subscription.generation,
                ":offset": offset,
              },
            },
          },
        ],
        options,
      ))
    )
      throw new DeliveryStoreError(
        "StaleMember",
        "Offset commit lost its subscription/session generation or monotonic position",
      );
  }
}

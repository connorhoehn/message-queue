import { createHash, randomUUID } from "node:crypto";
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
} from "@aws-sdk/client-dynamodb";
import {
  DynamoDBDocumentClient,
  GetCommand,
  QueryCommand,
  TransactWriteCommand,
} from "@aws-sdk/lib-dynamodb";
import { DdbDeliveryStore } from "../../src/storage/delivery/DdbDeliveryStore.js";

// Opt in explicitly. An unreachable endpoint fails, never produces passing
// no-op tests. Only the UUID-owned table is created/deleted.
const live = process.env.MQ_DDB_INTEGRATION === "1" ? describe : describe.skip;
live("transactional delivery v2 against DynamoDB Local", () => {
  const endpoint = process.env.DYNAMODB_ENDPOINT ?? "http://127.0.0.1:8000";
  const tableName = `mq-delivery-v2-${randomUUID()}`;
  const rawClients: DynamoDBClient[] = [];
  let created = false;
  let now = Date.now();
  let left: DdbDeliveryStore;
  let right: DdbDeliveryStore;
  let document: DynamoDBDocumentClient;
  let cleanup: DynamoDBClient;

  function client() {
    const raw = new DynamoDBClient({
      endpoint,
      region: "us-east-1",
      maxAttempts: 1,
      credentials: { accessKeyId: "test", secretAccessKey: "test" },
      requestHandler: { connectionTimeout: 1000, requestTimeout: 3000 },
    });
    rawClients.push(raw);
    return raw;
  }
  function store() {
    return new DdbDeliveryStore({
      tableName,
      client: DynamoDBDocumentClient.from(client(), {
        marshallOptions: { removeUndefinedValues: true },
      }),
      now: () => now,
      pageSize: 2,
    });
  }
  function faultStore(
    before: (command: unknown) => void | Promise<void>,
    after?: (command: unknown) => void,
  ) {
    const proxy = new Proxy(document, {
      get(target, property) {
        if (property === "send")
          return async (
            command: Parameters<typeof document.send>[0],
            options: object,
          ) => {
            await before(command);
            const result = await target.send(command, options);
            after?.(command);
            return result;
          };
        return Reflect.get(target, property);
      },
    });
    return new DdbDeliveryStore({
      client: proxy,
      tableName,
      now: () => now,
      pageSize: 2,
    });
  }
  beforeAll(async () => {
    const address = new URL(endpoint);
    if (
      address.protocol !== "http:" ||
      !["127.0.0.1", "localhost", "[::1]"].includes(address.hostname) ||
      address.username ||
      address.password
    ) {
      throw new Error(
        "This test only accepts a loopback HTTP DynamoDB endpoint",
      );
    }
    cleanup = client();
    await cleanup.send(
      new CreateTableCommand({
        TableName: tableName,
        BillingMode: "PAY_PER_REQUEST",
        KeySchema: [
          { AttributeName: "pk", KeyType: "HASH" },
          { AttributeName: "sk", KeyType: "RANGE" },
        ],
        AttributeDefinitions: [
          { AttributeName: "pk", AttributeType: "S" },
          { AttributeName: "sk", AttributeType: "S" },
        ],
      }),
    );
    created = true;
    document = DynamoDBDocumentClient.from(client(), {
      marshallOptions: { removeUndefinedValues: true },
    });
    left = store();
    right = store();
  }, 15000);
  afterAll(async () => {
    try {
      if (created)
        await cleanup.send(new DeleteTableCommand({ TableName: tableName }));
    } finally {
      for (const raw of rawClients) raw.destroy();
    }
  });

  test("competing ensure preserves one generation and detects config conflicts", async () => {
    const results = await Promise.all([
      left.ensureQueue("ensure"),
      right.ensureQueue("ensure"),
    ]);
    expect(results.filter((result) => result.created)).toHaveLength(1);
    expect(results[0].queue.generation).toBe(results[1].queue.generation);
    expect(
      (await right.ensureQueue("ensure", { visibility_timeout_seconds: 90 }))
        .conflicts,
    ).toEqual([
      { field: "visibility_timeout_seconds", current: 30, requested: 90 },
    ]);
  });

  test("a replacement client respects the live visibility deadline and durable receive count", async () => {
    const { queue } = await left.ensureQueue("restart", {
      visibility_timeout_seconds: 120,
    });
    const sent = await left.enqueue(queue, { body: "survive replacement" });
    const first = (await left.receive(queue)).messages[0];
    expect(first.message_id).toBe(sent.messageId);
    const replacement = store();
    expect((await replacement.receive(queue)).messages).toEqual([]);
    now += 120001;
    const next = (await replacement.receive(queue)).messages[0];
    expect(next.message_id).toBe(first.message_id);
    expect(next.approximate_receive_count).toBe(2);
    expect(next.first_receive_timestamp).toBe(first.first_receive_timestamp);
    expect(next.receipt_handle).not.toBe(first.receipt_handle);
    expect(await left.acknowledge(queue, first.receipt_handle)).toBe(false);
    expect(await left.renew(queue, first.receipt_handle, 30)).toBeNull();
    expect(await replacement.acknowledge(queue, next.receipt_handle)).toBe(
      true,
    );
    expect((await left.receive(queue)).messages).toEqual([]);
  });

  test("independent clients cannot both claim one message", async () => {
    for (let attempt = 0; attempt < 6; attempt++) {
      const { queue } = await left.ensureQueue(`race-${attempt}`);
      await left.enqueue(queue, { body: "one attempt" });
      const pages = await Promise.all([
        left.receive(queue),
        right.receive(queue),
      ]);
      const messages = pages.flatMap((page) => page.messages);
      expect(messages).toHaveLength(1);
      expect(await right.acknowledge(queue, messages[0].receipt_handle)).toBe(
        true,
      );
    }
  });

  test("concurrent enqueues retain every accepted body with distinct sequence numbers", async () => {
    const { queue } = await left.ensureQueue("enqueue-race");
    const sent = await Promise.all(
      Array.from({ length: 8 }, (_, index) =>
        (index % 2 ? left : right).enqueue(queue, { body: `body-${index}` }),
      ),
    );
    expect(new Set(sent.map((message) => message.sequence)).size).toBe(8);
    const received = (await store().receive(queue, { maxMessages: 10 }))
      .messages;
    expect(received).toHaveLength(8);
    expect(new Set(received.map((message) => message.message_id))).toEqual(
      new Set(sent.map((message) => message.messageId)),
    );
  });

  test("concurrent ACK and renewal have exactly one successful transition", async () => {
    const { queue } = await left.ensureQueue("ack-renew-race");
    await left.enqueue(queue, { body: "one receipt authority" });
    const message = (await left.receive(queue)).messages[0];
    const [acknowledged, rotated] = await Promise.all([
      left.acknowledge(queue, message.receipt_handle),
      right.renew(queue, message.receipt_handle, 60),
    ]);
    expect(Number(acknowledged) + Number(rotated !== null)).toBe(1);
    if (rotated) expect(await left.acknowledge(queue, rotated)).toBe(true);
    expect((await store().receive(queue)).messages).toEqual([]);
  });

  test("renewal rotates receipts atomically across clients and expires strictly", async () => {
    const { queue } = await left.ensureQueue("renew");
    await left.enqueue(queue, { body: "renew" });
    const message = (await left.receive(queue)).messages[0];
    const rotated = await right.renew(queue, message.receipt_handle, 120);
    expect(rotated).toBeTruthy();
    expect(await left.acknowledge(queue, message.receipt_handle)).toBe(false);
    expect(await left.renew(queue, message.receipt_handle, 60)).toBeNull();
    now += 30001;
    expect((await store().receive(queue)).messages).toEqual([]);
    now += 90000;
    expect(await left.acknowledge(queue, rotated!)).toBe(false);
    expect(await right.renew(queue, rotated!, 60)).toBeNull();
    expect(
      (await right.receive(queue)).messages[0].approximate_receive_count,
    ).toBe(2);
  });

  test("delay is committed with the body and survives replacement", async () => {
    const { queue } = await left.ensureQueue("delayed");
    const sent = await left.enqueue(queue, {
      body: "accepted delay",
      delaySeconds: 120,
    });
    expect((await store().receive(queue)).messages).toEqual([]);
    now += 120001;
    expect((await store().receive(queue)).messages[0].message_id).toBe(
      sent.messageId,
    );
  });

  test.each([undefined, 0, 120])(
    "append history preserves accepted eligibility after ACK (override=%s)",
    async (delaySeconds) => {
      const { queue } = await left.ensureQueue(
        `append-delay-${String(delaySeconds)}`,
        {
          delay_seconds: 5,
        },
      );
      const acceptedAt = now;
      const eligibleAt = acceptedAt + (delaySeconds ?? 5) * 1000;
      const sent = await left.enqueue(queue, {
        body: "replayable delay",
        delaySeconds,
      });
      now = eligibleAt + 1;
      const message = (await store().receive(queue)).messages[0];
      expect(message.message_id).toBe(sent.messageId);
      expect(await right.acknowledge(queue, message.receipt_handle)).toBe(true);
      const history = await document.send(
        new GetCommand({
          TableName: tableName,
          Key: {
            pk: `v2#queue#${queue.name}#${queue.generation}`,
            sk: `a#${sent.sequence.padStart(16, "0")}`,
          },
          ConsistentRead: true,
        }),
      );
      // Default delivery is gone. A new subscription must not infer this
      // timestamp from today's queue configuration or the time of replay.
      expect(history.Item).toMatchObject({ sentAt: acceptedAt, eligibleAt });
    },
  );

  test("discovery advances past ineligible pages and a bounded cursor resumes safely", async () => {
    const { queue } = await left.ensureQueue("pages");
    for (let item = 0; item < 5; item++)
      await left.enqueue(queue, { body: "delayed", delaySeconds: 120 });
    const sent = await left.enqueue(queue, { body: "eligible" });
    const first = await left.receive(queue, { maxPages: 1 });
    expect(first.messages).toEqual([]);
    expect(first.cursor).toBeTruthy();
    const next = await right.receive(queue, { cursor: first.cursor });
    expect(next.messages[0].message_id).toBe(sent.messageId);
  });

  test("queue deletion/recreation fences old attempts and stale enqueue", async () => {
    const { queue } = await left.ensureQueue("generation");
    await left.enqueue(queue, { body: "old" });
    const old = (await left.receive(queue)).messages[0];
    expect(await right.deleteQueue(queue)).toBe(true);
    const next = (await right.ensureQueue("generation")).queue;
    expect(next.generation).not.toBe(queue.generation);
    expect(await left.acknowledge(queue, old.receipt_handle)).toBe(false);
    expect(await left.renew(queue, old.receipt_handle, 60)).toBeNull();
    expect(await left.deleteQueue(queue)).toBe(false);
    await expect(left.enqueue(queue, { body: "stale" })).rejects.toMatchObject({
      code: "StaleQueue",
    });
    expect((await right.receive(next)).messages).toEqual([]);
  });

  test("retention expiry blocks delivery and receipt mutations without relying on TTL", async () => {
    const { queue } = await left.ensureQueue("retention", {
      message_retention_period_seconds: 60,
    });
    await left.enqueue(queue, { body: "expired" });
    const message = (await left.receive(queue, { visibilitySeconds: 120 }))
      .messages[0];
    now += 60001;
    expect(await right.acknowledge(queue, message.receipt_handle)).toBe(false);
    expect(await right.renew(queue, message.receipt_handle, 120)).toBeNull();
    expect((await right.receive(queue)).messages).toEqual([]);
  });

  test("transaction refusal never returns a delivery", async () => {
    const { queue } = await left.ensureQueue("refused");
    await left.enqueue(queue, { body: "must claim first" });
    const refusing = faultStore((command) => {
      if (command instanceof TransactWriteCommand) {
        const update = command.input.TransactItems?.find((item) =>
          item.Update?.UpdateExpression?.includes("receiveCount"),
        )?.Update;
        if (update?.ExpressionAttributeValues)
          update.ExpressionAttributeValues[":previous"] = -1;
      }
    });
    expect((await refusing.receive(queue)).messages).toEqual([]);
    expect(
      (await right.receive(queue)).messages[0].approximate_receive_count,
    ).toBe(1);
  });

  test("storage write failure fails enqueue/claim/ack without a memory fallback", async () => {
    const { queue } = await left.ensureQueue("failed");
    const broken = faultStore((command) => {
      if (command instanceof TransactWriteCommand)
        throw new Error("injected unavailable storage");
    });
    await expect(
      broken.enqueue(queue, { body: "not committed" }),
    ).rejects.toThrow("injected unavailable storage");
    expect((await right.receive(queue)).messages).toEqual([]);
    await left.enqueue(queue, { body: "committed" });
    await expect(broken.receive(queue)).rejects.toThrow(
      "injected unavailable storage",
    );
    const message = (await right.receive(queue)).messages[0];
    await expect(
      broken.acknowledge(queue, message.receipt_handle),
    ).rejects.toThrow("injected unavailable storage");
    expect(await left.acknowledge(queue, message.receipt_handle)).toBe(true);
  });

  test("lost transaction response leaves committed body recoverable and leased attempt fenced", async () => {
    const { queue } = await left.ensureQueue("lost-response");
    const lost = faultStore(
      () => {},
      (command) => {
        if (command instanceof TransactWriteCommand)
          throw new Error("injected lost response");
      },
    );
    await expect(
      lost.enqueue(queue, { body: "committed despite uncertain response" }),
    ).rejects.toThrow("injected lost response");
    await expect(lost.receive(queue)).rejects.toThrow("injected lost response");
    expect((await right.receive(queue)).messages).toEqual([]);
    now += 30001;
    const message = (await store().receive(queue)).messages[0];
    expect(message.body).toBe("committed despite uncertain response");
    expect(message.approximate_receive_count).toBe(2);
  });

  test("ACK retains append history for future subscriptions and cancellation makes no mutation", async () => {
    const { queue } = await left.ensureQueue("append");
    const controller = new AbortController();
    controller.abort(new Error("cancelled"));
    await expect(
      left.enqueue(queue, { body: "cancelled", signal: controller.signal }),
    ).rejects.toThrow("cancelled");
    await left.enqueue(queue, { body: "retained history" });
    const message = (await left.receive(queue)).messages[0];
    expect(await right.acknowledge(queue, message.receipt_handle)).toBe(true);
    const log = await document.send(
      new QueryCommand({
        TableName: tableName,
        ConsistentRead: true,
        KeyConditionExpression: "pk = :pk AND begins_with(sk, :prefix)",
        ExpressionAttributeValues: {
          ":pk": `v2#queue#${queue.name}#${queue.generation}`,
          ":prefix": "a#",
        },
      }),
    );
    expect(log.Items?.map((item) => item.body)).toEqual(["retained history"]);
  });
  test("FIFO blocks delayed and leased heads while other groups progress across replacement", async () => {
    const { queue } = await left.ensureQueue("ordered.fifo", {
      fifo_queue: true,
      content_based_deduplication: true,
    });
    await left.enqueue(queue, {
      body: "first",
      groupId: "a",
      delaySeconds: 10,
    });
    await right.enqueue(queue, { body: "second", groupId: "a" });
    await left.enqueue(queue, { body: "independent", groupId: "b" });
    const other = (await store().receive(queue, { maxMessages: 10 })).messages;
    expect(other.map((m) => m.body)).toEqual(["independent"]);
    now += 10001;
    const head = (await store().receive(queue, { maxMessages: 10 })).messages;
    expect(head.map((m) => m.body)).toEqual(["first"]);
    expect(head[0].message_group_id).toBe("a");
    expect((await right.receive(queue, { maxMessages: 10 })).messages).toEqual(
      [],
    );
    expect(await right.acknowledge(queue, head[0].receipt_handle)).toBe(true);
    expect((await store().receive(queue)).messages.map((m) => m.body)).toEqual([
      "second",
    ]);
  });

  test("FIFO deduplication retains the accepted response after ACK and replacement, then expires logically", async () => {
    const { queue } = await left.ensureQueue("dedup.fifo", {
      fifo_queue: true,
    });
    const sent = await left.enqueue(queue, {
      body: "original",
      groupId: "a",
      dedupId: "same",
    });
    const first = (await right.receive(queue)).messages[0];
    expect(await right.acknowledge(queue, first.receipt_handle)).toBe(true);
    expect(
      await store().enqueue(queue, {
        body: "changed payload",
        groupId: "b",
        dedupId: "same",
      }),
    ).toEqual(sent);
    expect((await left.receive(queue)).messages).toEqual([]);
    now += 300001;
    const next = await store().enqueue(queue, {
      body: "next window",
      groupId: "a",
      dedupId: "same",
    });
    expect(next.messageId).not.toBe(sent.messageId);
    expect((await right.receive(queue)).messages[0].body).toBe("next window");
  });

  test("content deduplication honors queue and message-group scopes", async () => {
    for (const scope of ["queue", "messageGroup"] as const) {
      const { queue } = await left.ensureQueue(`scope-${scope}.fifo`, {
        fifo_queue: true,
        content_based_deduplication: true,
        deduplication_scope: scope,
      });
      const a = await left.enqueue(queue, { body: "identical", groupId: "a" });
      const staleHint = {
        ...queue,
        configuration: {
          ...queue.configuration,
          deduplication_scope:
            scope === "queue" ? ("messageGroup" as const) : ("queue" as const),
        },
      };
      const b = await right.enqueue(staleHint, {
        body: "identical",
        groupId: "b",
      });
      expect(a.messageId === b.messageId).toBe(scope === "queue");
      const received = (await store().receive(queue, { maxMessages: 10 }))
        .messages;
      expect(received).toHaveLength(scope === "queue" ? 1 : 2);
      expect(
        received.every((m) => m.message_deduplication_id?.length === 64),
      ).toBe(true);
    }
  });

  test("concurrent duplicate sends accept one FIFO node with one stable response", async () => {
    const { queue } = await left.ensureQueue("dedup-race.fifo", {
      fifo_queue: true,
    });
    const results = await Promise.all(
      Array.from({ length: 8 }, (_, i) =>
        (i % 2 ? left : right).enqueue(queue, {
          body: "one",
          groupId: "a",
          dedupId: "one",
        }),
      ),
    );
    for (const result of results) expect(result).toEqual(results[0]);
    const messages = (await store().receive(queue, { maxMessages: 10 }))
      .messages;
    expect(messages).toHaveLength(1);
    expect(await right.acknowledge(queue, messages[0].receipt_handle)).toBe(
      true,
    );
    expect((await store().receive(queue)).messages).toEqual([]);
  });

  test("failed FIFO acceptance does not consume dedup, and lost responses recover the original response", async () => {
    const { queue } = await left.ensureQueue("dedup-failure.fifo", {
      fifo_queue: true,
    });
    const message = { body: "committed once", groupId: "a", dedupId: "one" };
    const broken = faultStore((command) => {
      if (command instanceof TransactWriteCommand)
        throw new Error("before commit");
    });
    await expect(broken.enqueue(queue, message)).rejects.toThrow(
      "before commit",
    );
    expect((await right.receive(queue)).messages).toEqual([]);
    const lost = faultStore(
      () => {},
      (command) => {
        if (command instanceof TransactWriteCommand)
          throw new Error("after commit");
      },
    );
    await expect(lost.enqueue(queue, message)).rejects.toThrow("after commit");
    const recovered = await store().enqueue(queue, message);
    const first = (await right.receive(queue)).messages[0];
    expect(first.message_id).toBe(recovered.messageId);
    expect(first.sequence_number).toBe("1");
    expect(await right.acknowledge(queue, first.receipt_handle)).toBe(true);
    expect((await store().receive(queue)).messages).toEqual([]);
  });

  test("an enqueue racing last-head ACK cannot orphan the new tail", async () => {
    const { queue } = await left.ensureQueue("head-tail-race.fifo", {
      fifo_queue: true,
      content_based_deduplication: true,
    });
    await left.enqueue(queue, { body: "head", groupId: "a" });
    const head = (await right.receive(queue)).messages[0];
    let injected = false;
    const racing = faultStore(async (command) => {
      if (command instanceof TransactWriteCommand && !injected) {
        injected = true;
        await right.enqueue(queue, { body: "new tail", groupId: "a" });
      }
    });
    expect(await racing.acknowledge(queue, head.receipt_handle)).toBe(true);
    expect(injected).toBe(true);
    const tail = (await store().receive(queue)).messages[0];
    expect(tail.body).toBe("new tail");
    expect(await left.acknowledge(queue, tail.receipt_handle)).toBe(true);
    await right.enqueue(queue, { body: "new group incarnation", groupId: "a" });
    expect((await store().receive(queue)).messages[0].body).toBe(
      "new group incarnation",
    );
  });

  test("retention unlinks expired FIFO heads without stranding a younger tail", async () => {
    const { queue } = await left.ensureQueue("fifo-retention.fifo", {
      fifo_queue: true,
      content_based_deduplication: true,
      message_retention_period_seconds: 60,
    });
    await left.enqueue(queue, { body: "expire", groupId: "a" });
    const head = (await right.receive(queue, { visibilitySeconds: 120 }))
      .messages[0];
    now += 30000;
    await right.enqueue(queue, { body: "survive", groupId: "a" });
    now += 30001;
    const tail = (await store().receive(queue)).messages[0];
    expect(tail.body).toBe("survive");
    expect(await right.acknowledge(queue, head.receipt_handle)).toBe(false);
    expect(await left.acknowledge(queue, tail.receipt_handle)).toBe(true);
  });

  test("FIFO validates required IDs and queue policy before accepting a body", async () => {
    await expect(left.ensureQueue("invalid.fifo")).rejects.toMatchObject({
      code: "InvalidParameterValue",
    });
    await expect(
      left.ensureQueue("invalid-scope", {
        deduplication_scope: "messageGroup",
      }),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    const { queue } = await left.ensureQueue("fifo-validation", {
      fifo_queue: true,
    });
    await expect(
      left.enqueue(queue, { body: "no group", dedupId: "id" }),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    await expect(
      left.enqueue(queue, { body: "no dedup", groupId: "a" }),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    expect((await right.receive(queue)).messages).toEqual([]);
  });
  test("concurrent FIFO enqueues retain one linked order and ACK racing enqueue retries safely", async () => {
    const { queue } = await left.ensureQueue("fifo-enqueue-race", {
      fifo_queue: true,
      content_based_deduplication: true,
    });
    const accepted = await Promise.all(
      Array.from({ length: 8 }, (_, i) =>
        (i % 2 ? left : right).enqueue(queue, {
          body: `body-${i}`,
          groupId: "a",
        }),
      ),
    );
    for (const sent of accepted.sort(
      (a, b) => Number(a.sequence) - Number(b.sequence),
    )) {
      const message = (await store().receive(queue, { maxMessages: 10 }))
        .messages;
      expect(message.map((m) => m.message_id)).toEqual([sent.messageId]);
      expect(await right.acknowledge(queue, message[0].receipt_handle)).toBe(
        true,
      );
    }
    await left.enqueue(queue, { body: "last", groupId: "a" });
    const head = (await left.receive(queue)).messages[0];
    let injected = false;
    const racing = faultStore(async (command) => {
      if (command instanceof TransactWriteCommand && !injected) {
        injected = true;
        expect(await right.acknowledge(queue, head.receipt_handle)).toBe(true);
      }
    });
    await racing.enqueue(queue, { body: "after removal", groupId: "a" });
    expect((await store().receive(queue)).messages[0].body).toBe(
      "after removal",
    );
  });

  test("DLQ exhaustion transfers exactly once across competing clients and preserves event metadata", async () => {
    const { queue: target } = await left.ensureQueue("dead-letters");
    const { queue } = await left.ensureQueue("poison", {
      visibility_timeout_seconds: 1,
      redrive_policy: {
        dead_letter_target_arn: "arn:message-queue:queue:dead-letters",
        max_receive_count: 2,
      },
    });
    await left.enqueue(queue, {
      body: "poison",
      systemAttributes: { EventName: "job.failed", SchemaVersion: "2" },
    });
    const first = (await right.receive(queue)).messages[0];
    expect(first.approximate_receive_count).toBe(1);
    expect((await store().receive(queue)).messages).toEqual([]);
    now += 1001;
    expect(
      (await store().receive(queue)).messages[0].approximate_receive_count,
    ).toBe(2);
    now += 1001;
    const pages = await Promise.all([
      left.receive(queue),
      right.receive(queue),
    ]);
    expect(pages.flatMap((p) => p.messages)).toEqual([]);
    const moved = (await store().receive(target, { maxMessages: 10 })).messages;
    expect(moved).toHaveLength(1);
    expect(moved[0]).toMatchObject({
      body: "poison",
      approximate_receive_count: 1,
      system_attributes: {
        EventName: "job.failed",
        SchemaVersion: "2",
        DeadLetterSourceQueue: "poison",
        DeadLetterSourceMessageId: first.message_id,
        DeadLetterReceiveCount: "2",
      },
    });
    expect(await left.acknowledge(queue, first.receipt_handle)).toBe(false);
    expect(await right.acknowledge(target, moved[0].receipt_handle)).toBe(true);
    expect((await store().receive(target)).messages).toEqual([]);
  });

  test("failed DLQ transaction retains source and lost response cannot duplicate destination", async () => {
    const { queue: target } = await left.ensureQueue("failed-dlq");
    const { queue } = await left.ensureQueue("failed-source", {
      visibility_timeout_seconds: 1,
      redrive_policy: {
        dead_letter_target_arn: "arn:message-queue:queue:failed-dlq",
        max_receive_count: 1,
      },
    });
    await left.enqueue(queue, { body: "retained" });
    await left.receive(queue);
    now += 1001;
    const isTransfer = (command: unknown) =>
      command instanceof TransactWriteCommand &&
      command.input.TransactItems?.some((item) =>
        item.Put?.Item?.sk?.startsWith("t#"),
      );
    const broken = faultStore((command) => {
      if (isTransfer(command)) throw new Error("before transfer commit");
    });
    await expect(broken.receive(queue)).rejects.toThrow(
      "before transfer commit",
    );
    expect(await right.inspect(queue)).toMatchObject({ ready: 1 });
    expect((await right.receive(target)).messages).toEqual([]);
    const lost = faultStore(
      () => {},
      (command) => {
        if (isTransfer(command)) throw new Error("after transfer commit");
      },
    );
    await expect(lost.receive(queue)).rejects.toThrow("after transfer commit");
    expect((await store().receive(queue)).messages).toEqual([]);
    const messages = (await store().receive(target, { maxMessages: 10 }))
      .messages;
    expect(messages.map((m) => m.body)).toEqual(["retained"]);
    expect(await right.acknowledge(target, messages[0].receipt_handle)).toBe(
      true,
    );
    expect((await left.receive(queue)).messages).toEqual([]);
    expect((await right.receive(target)).messages).toEqual([]);
  });

  test("target deletion at the transfer boundary keeps the source until a new target is available", async () => {
    const { queue: target } = await left.ensureQueue("replace-dlq");
    const { queue } = await left.ensureQueue("replace-source", {
      visibility_timeout_seconds: 1,
      redrive_policy: {
        dead_letter_target_arn: "arn:message-queue:queue:replace-dlq",
        max_receive_count: 1,
      },
    });
    await left.enqueue(queue, { body: "survive target loss" });
    await left.receive(queue);
    now += 1001;
    let injected = false;
    const racing = faultStore(async (command) => {
      if (command instanceof TransactWriteCommand && !injected) {
        injected = true;
        expect(await right.deleteQueue(target)).toBe(true);
      }
    });
    await expect(racing.receive(queue)).rejects.toMatchObject({
      code: "DeadLetterUnavailable",
    });
    expect(await right.inspect(queue)).toMatchObject({ ready: 1 });
    const replacement = (await right.ensureQueue(target.name)).queue;
    expect((await store().receive(queue)).messages).toEqual([]);
    expect((await left.receive(replacement)).messages[0].body).toBe(
      "survive target loss",
    );
  });

  test("FIFO DLQ transfer progresses source head and respects destination head atomically", async () => {
    const { queue: target } = await left.ensureQueue("fifo-dlq.fifo", {
      fifo_queue: true,
      content_based_deduplication: true,
    });
    const { queue } = await left.ensureQueue("fifo-source.fifo", {
      fifo_queue: true,
      content_based_deduplication: true,
      visibility_timeout_seconds: 1,
      redrive_policy: {
        dead_letter_target_arn: "arn:message-queue:queue:fifo-dlq.fifo",
        max_receive_count: 1,
      },
    });
    await left.enqueue(target, { body: "destination head", groupId: "a" });
    const targetHead = (await right.receive(target)).messages[0];
    await left.enqueue(queue, { body: "poison head", groupId: "a" });
    await right.enqueue(queue, { body: "healthy tail", groupId: "a" });
    const sourceHead = (await left.receive(queue)).messages[0];
    now += 1001;
    expect((await store().receive(queue)).messages[0].body).toBe(
      "healthy tail",
    );
    expect((await store().receive(target)).messages).toEqual([]);
    expect(await right.acknowledge(target, targetHead.receipt_handle)).toBe(
      true,
    );
    const poison = (await store().receive(target)).messages[0];
    expect(poison.body).toBe("poison head");
    expect(poison.message_group_id).toBe("a");
    expect(await right.acknowledge(queue, sourceHead.receipt_handle)).toBe(
      false,
    );
    expect(await left.acknowledge(target, poison.receipt_handle)).toBe(true);
  });

  test("DLQ policy creation rejects missing targets, mismatched types and cycles, and fences a replaced chain", async () => {
    const policy = (name: string) => ({
      redrive_policy: {
        dead_letter_target_arn: `arn:message-queue:queue:${name}`,
        max_receive_count: 1,
      },
    });
    await expect(
      left.ensureQueue("self", policy("self")),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    await expect(
      left.ensureQueue("missing", policy("absent")),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    const b = (await left.ensureQueue("cycle-b")).queue;
    await expect(
      left.ensureQueue("wrong-mode.fifo", {
        ...policy("cycle-b"),
        fifo_queue: true,
      }),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    await left.ensureQueue("cycle-a", policy("cycle-b"));
    expect(await right.deleteQueue(b)).toBe(true);
    await expect(
      right.ensureQueue("cycle-b", policy("cycle-a")),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    const old = (await right.ensureQueue("chain-target")).queue;
    let replaced = false;
    const racing = faultStore(async (command) => {
      if (command instanceof TransactWriteCommand && !replaced) {
        replaced = true;
        expect(await right.deleteQueue(old)).toBe(true);
        await right.ensureQueue(old.name);
      }
    });
    await expect(
      racing.ensureQueue("chain-source", policy(old.name)),
    ).rejects.toMatchObject({ code: "Contention" });
    expect(await right.getQueue("chain-source")).toBeNull();
    expect(
      (await right.ensureQueue("chain-source", policy(old.name))).created,
    ).toBe(true);
  });
  test("producer deduplication cannot suppress a FIFO dead-letter transfer", async () => {
    const { queue: target } = await left.ensureQueue("dedup-dlq.fifo", {
      fifo_queue: true,
    });
    const { queue } = await left.ensureQueue("dedup-source.fifo", {
      fifo_queue: true,
      visibility_timeout_seconds: 1,
      redrive_policy: {
        dead_letter_target_arn: "arn:message-queue:queue:dedup-dlq.fifo",
        max_receive_count: 1,
      },
    });
    const source = await left.enqueue(queue, {
      body: "poison must remain",
      groupId: "a",
      dedupId: "original",
    });
    const transferId = createHash("sha256")
      .update(
        JSON.stringify([queue.generation, "default", Number(source.sequence)]),
      )
      .digest("hex");
    await right.enqueue(target, {
      body: "producer reservation",
      groupId: "a",
      dedupId: transferId,
    });
    const reservation = (await right.receive(target)).messages[0];
    expect(await right.acknowledge(target, reservation.receipt_handle)).toBe(
      true,
    );
    await left.receive(queue);
    now += 1001;
    expect((await store().receive(queue)).messages).toEqual([]);
    expect((await right.receive(target)).messages[0].body).toBe(
      "poison must remain",
    );
  });

  test("retention expiring while a DLQ target is read prevents transfer", async () => {
    const { queue: target } = await left.ensureQueue("retention-dlq");
    const { queue } = await left.ensureQueue("retention-source", {
      message_retention_period_seconds: 60,
      visibility_timeout_seconds: 1,
      redrive_policy: {
        dead_letter_target_arn: "arn:message-queue:queue:retention-dlq",
        max_receive_count: 1,
      },
    });
    await left.enqueue(queue, { body: "expire during reads" });
    await left.receive(queue);
    now += 59000;
    let advanced = false;
    const slow = faultStore((command) => {
      if (
        command instanceof GetCommand &&
        command.input.Key?.pk === "v2#queues" &&
        command.input.Key?.sk === target.name &&
        !advanced
      ) {
        now += 2000;
        advanced = true;
      }
    });
    expect((await slow.receive(queue)).messages).toEqual([]);
    expect(advanced).toBe(true);
    expect((await right.receive(target)).messages).toEqual([]);
    expect((await store().receive(queue)).messages).toEqual([]);
  });
  test("broker metadata does not prevent dead-letter delivery at the configured message-size boundary", async () => {
    const { queue: target } = await left.ensureQueue("size-dlq", {
      max_message_size_bytes: 64,
    });
    const { queue } = await left.ensureQueue("size-source", {
      max_message_size_bytes: 64,
      visibility_timeout_seconds: 1,
      redrive_policy: {
        dead_letter_target_arn: "arn:message-queue:queue:size-dlq",
        max_receive_count: 1,
      },
    });
    const body = "x".repeat(60);
    await left.enqueue(queue, { body });
    await right.receive(queue);
    now += 1001;
    expect((await store().receive(queue)).messages).toEqual([]);
    expect((await right.receive(target)).messages[0].body).toBe(body);
  });
});

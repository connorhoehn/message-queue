import { randomUUID } from "node:crypto";
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
} from "@aws-sdk/client-dynamodb";
import {
  DynamoDBDocumentClient,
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
    before: (command: unknown) => void,
    after?: (command: unknown) => void,
  ) {
    const proxy = new Proxy(document, {
      get(target, property) {
        if (property === "send")
          return async (
            command: Parameters<typeof document.send>[0],
            options: object,
          ) => {
            before(command);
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
});

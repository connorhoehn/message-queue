import { randomUUID } from "node:crypto";
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
} from "@aws-sdk/client-dynamodb";
import {
  DynamoDBDocumentClient,
  TransactWriteCommand,
  UpdateCommand,
} from "@aws-sdk/lib-dynamodb";
import { DdbDeliveryStore } from "../../src/storage/delivery/DdbDeliveryStore.js";

// Opt in explicitly. An unreachable endpoint fails, never produces passing
// no-op tests. Only the UUID-owned table is created/deleted.
const live = process.env.MQ_DDB_INTEGRATION === "1" ? describe : describe.skip;
live("durable subscription scopes against DynamoDB Local", () => {
  const endpoint = process.env.DYNAMODB_ENDPOINT ?? "http://127.0.0.1:8000";
  const tableName = `mq-subscriptions-${randomUUID()}`;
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

  test("independent subscriptions each receive a copy while same-scope workers compete", async () => {
    const { queue } = await left.ensureQueue("fanout");
    await left.enqueue(queue, { body: "one event" });
    const groups = await Promise.all(
      ["alpha", "beta"].map((id) =>
        left.subscriptions.ensure(queue, id, "earliest"),
      ),
    );
    const subscription = groups[0]!.subscription;
    const competing = await Promise.all([
      left.receive(queue, { subscription }),
      right.receive(queue, { subscription }),
    ]);
    expect(competing.flatMap((page) => page.messages)).toHaveLength(1);
    const first = competing.flatMap((page) => page.messages)[0]!;
    expect(await store().acknowledge(queue, first.receipt_handle)).toBe(true);
    expect((await left.receive(queue, { subscription })).messages).toEqual([]);
    expect(
      (await right.receive(queue, { subscription: groups[1]!.subscription }))
        .messages[0]!.message_id,
    ).toBe(first.message_id);
    expect((await left.receive(queue)).messages[0]!.message_id).toBe(
      first.message_id,
    );
  });

  test("default ACK retains replay, original delay and independent receive count", async () => {
    const { queue } = await left.ensureQueue("replay-delay", {
      delay_seconds: 10,
    });
    await left.enqueue(queue, { body: "history" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "later",
      "earliest",
    );
    expect((await right.receive(queue, { subscription })).messages).toEqual([]);
    now += 10001;
    const original = (await left.receive(queue)).messages[0]!;
    expect(await left.acknowledge(queue, original.receipt_handle)).toBe(true);
    const replayed = (await store().receive(queue, { subscription }))
      .messages[0]!;
    expect(replayed.message_id).toBe(original.message_id);
    expect(replayed.approximate_receive_count).toBe(1);
    expect(replayed.sent_timestamp).toBe(original.sent_timestamp);
  });

  test("latest starts at an atomic send boundary, preserves policy and survives last-member departure", async () => {
    const { queue } = await left.ensureQueue("latest");
    let raced = false;
    const racing = faultStore(async (command) => {
      if (
        !raced &&
        command instanceof TransactWriteCommand &&
        command.input.TransactItems?.some(
          (item) => item.Put?.Item?.startPosition === "latest",
        )
      ) {
        raced = true;
        await left.enqueue(queue, { body: "before boundary" });
      }
    });
    const { subscription } = await racing.subscriptions.ensure(
      queue,
      "group",
      "latest",
    );
    expect(subscription.cursor).toBe(1);
    expect(
      (await right.subscriptions.ensure(queue, "group", "latest")).created,
    ).toBe(false);
    await expect(
      right.subscriptions.ensure(queue, "group", "earliest"),
    ).rejects.toMatchObject({ code: "SubscriptionConflict" });
    const member = await left.subscriptions.join(queue, subscription, "worker");
    expect(await right.subscriptions.leave(queue, subscription, member)).toBe(
      true,
    );
    await left.enqueue(queue, { body: "while offline" });
    await store().subscriptions.join(queue, subscription, "replacement");
    const result = await store().receive(queue, {
      subscription,
      maxMessages: 10,
    });
    expect(result.messages.map((message) => message.body)).toEqual([
      "while offline",
    ]);
  });

  test("worker expiry and same-ID replacement fence heartbeat, leave and offsets without deleting backlog", async () => {
    const { queue } = await left.ensureQueue("membership");
    await left.enqueue(queue, { body: "retained" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    await left.subscriptions.expand(queue, subscription);
    const old = await left.subscriptions.join(queue, subscription, "worker", 1);
    now += 1001;
    await expect(
      right.subscriptions.heartbeat(queue, subscription, old),
    ).rejects.toMatchObject({ code: "StaleMember" });
    await expect(
      right.subscriptions.commitOffset(queue, subscription, old, 1),
    ).rejects.toMatchObject({ code: "StaleMember" });
    const first = await right.subscriptions.join(queue, subscription, "worker");
    const replacement = await left.subscriptions.join(
      queue,
      subscription,
      "worker",
    );
    expect(replacement.token).not.toBe(first.token);
    expect(await right.subscriptions.leave(queue, subscription, first)).toBe(
      false,
    );
    await expect(
      right.subscriptions.heartbeat(queue, subscription, first),
    ).rejects.toMatchObject({ code: "StaleMember" });
    const extended = await right.subscriptions.heartbeat(
      queue,
      subscription,
      replacement,
      60,
    );
    expect(extended.expiresAt).toBe(now + 60000);
    await left.subscriptions.commitOffset(queue, subscription, extended, 1);
    await expect(
      left.subscriptions.commitOffset(queue, subscription, extended, 0),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    await expect(
      left.subscriptions.commitOffset(queue, subscription, extended, 2),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    expect(
      (await left.subscriptions.get(queue, "group"))?.committedOffset,
    ).toBe(1);
    // Offsets cannot implicitly acknowledge or skip delivery.
    expect(
      (await right.receive(queue, { subscription })).messages[0]!.body,
    ).toBe("retained");
  });

  test("unsubscribe/re-subscribe fences old receipts, worker sessions, expansion and offsets", async () => {
    const { queue } = await left.ensureQueue("generations");
    await left.enqueue(queue, { body: "retained" });
    const { subscription: old } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    const worker = await left.subscriptions.join(queue, old, "worker");
    const message = (await left.receive(queue, { subscription: old }))
      .messages[0]!;
    expect(await right.subscriptions.remove(queue, old)).toBe(true);
    const { subscription: current } = await right.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    expect(current.generation).not.toBe(old.generation);
    expect(await left.acknowledge(queue, message.receipt_handle)).toBe(false);
    expect(await left.renew(queue, message.receipt_handle, 30)).toBeNull();
    expect(await left.subscriptions.remove(queue, old)).toBe(false);
    await expect(
      left.receive(queue, { subscription: old }),
    ).rejects.toMatchObject({ code: "StaleSubscription" });
    await expect(left.subscriptions.expand(queue, old)).rejects.toMatchObject({
      code: "StaleSubscription",
    });
    await expect(
      left.subscriptions.heartbeat(queue, old, worker),
    ).rejects.toMatchObject({ code: "StaleMember" });
    await expect(
      left.subscriptions.commitOffset(queue, old, worker, 1),
    ).rejects.toMatchObject({ code: "StaleSubscription" });
    expect(
      (await right.receive(queue, { subscription: current })).messages[0]!
        .message_id,
    ).toBe(message.message_id);
  });

  const expansion = (command: unknown) =>
    command instanceof TransactWriteCommand &&
    command.input.TransactItems?.some(
      (item) => item.Update?.UpdateExpression === "SET #cursor = :next",
    );

  test("lost expansion response never recreates an ACKed copy on retry", async () => {
    const { queue } = await left.ensureQueue("uncertain-expansion");
    await left.enqueue(queue, { body: "one" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    let lost = false;
    const uncertain = faultStore(
      () => {},
      (command) => {
        if (!lost && expansion(command)) {
          lost = true;
          throw new Error("lost committed response");
        }
      },
    );
    await expect(
      uncertain.subscriptions.expand(queue, subscription),
    ).rejects.toThrow("lost committed response");
    const received = (await right.receive(queue, { subscription }))
      .messages[0]!;
    expect(await right.acknowledge(queue, received.receipt_handle)).toBe(true);
    expect(
      await uncertain.subscriptions.expand(queue, subscription),
    ).toMatchObject({ copied: 0, cursor: 1 });
    expect((await store().receive(queue, { subscription })).messages).toEqual(
      [],
    );
  });

  test("failed expansion commits neither cursor nor copies", async () => {
    const { queue } = await left.ensureQueue("failed-expansion");
    await left.enqueue(queue, { body: "one" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    const failed = faultStore((command) => {
      if (expansion(command)) throw new Error("storage unavailable");
    });
    await expect(
      failed.subscriptions.expand(queue, subscription),
    ).rejects.toThrow("storage unavailable");
    expect((await right.subscriptions.get(queue, "group"))?.cursor).toBe(0);
    expect(
      (await right.receive(queue, { subscription })).messages,
    ).toHaveLength(1);
  });

  test("concurrent materialization and ACK never resurrect a consumed delivery", async () => {
    const { queue } = await left.ensureQueue("cursor-race");
    await left.enqueue(queue, { body: "one" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    let raced = false;
    const delayed = faultStore(async (command) => {
      if (!raced && expansion(command)) {
        raced = true;
        const message = (await right.receive(queue, { subscription }))
          .messages[0]!;
        expect(await right.acknowledge(queue, message.receipt_handle)).toBe(
          true,
        );
      }
    });
    expect(
      await delayed.subscriptions.expand(queue, subscription),
    ).toMatchObject({ cursor: 1, copied: 0 });
    expect((await left.receive(queue, { subscription })).messages).toEqual([]);
  });

  test("unsubscribe wins against an in-flight expansion and never touches the new generation", async () => {
    const { queue } = await left.ensureQueue("delete-expansion");
    await left.enqueue(queue, { body: "one" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    let raced = false;
    const delayed = faultStore(async (command) => {
      if (!raced && expansion(command)) {
        raced = true;
        await right.subscriptions.remove(queue, subscription);
        await right.subscriptions.ensure(queue, "group", "latest");
      }
    });
    await expect(
      delayed.subscriptions.expand(queue, subscription),
    ).rejects.toMatchObject({ code: "StaleSubscription" });
    const current = (await right.subscriptions.get(queue, "group"))!;
    expect(current.generation).not.toBe(subscription.generation);
    expect(
      (await right.receive(queue, { subscription: current })).messages,
    ).toEqual([]);
  });

  test.each(["expand", "ack"])(
    "FIFO batch expansion and last-head ACK race (%s first)",
    async (first) => {
      const { queue } = await left.ensureQueue(`fifo-${first}.fifo`, {
        fifo_queue: true,
        content_based_deduplication: true,
      });
      await left.enqueue(queue, { body: "first", groupId: "g" });
      const { subscription } = await left.subscriptions.ensure(
        queue,
        "group",
        "earliest",
      );
      const head = (await left.receive(queue, { subscription })).messages[0]!;
      await left.enqueue(queue, { body: "second", groupId: "g" });
      await left.enqueue(queue, { body: "third", groupId: "g" });
      let raced = false;
      const delayed = faultStore(async (command) => {
        if (raced || !(command instanceof TransactWriteCommand)) return;
        if (
          first === "expand" &&
          command.input.TransactItems?.some((item) =>
            item.Delete?.Key?.sk?.startsWith("d#"),
          )
        ) {
          raced = true;
          await right.subscriptions.expand(queue, subscription);
        } else if (first === "ack" && expansion(command)) {
          raced = true;
          expect(await right.acknowledge(queue, head.receipt_handle)).toBe(
            true,
          );
        }
      });
      if (first === "expand")
        expect(await delayed.acknowledge(queue, head.receipt_handle)).toBe(
          true,
        );
      else await delayed.subscriptions.expand(queue, subscription);
      for (const body of ["second", "third"]) {
        const result = (
          await store().receive(queue, { subscription, maxMessages: 10 })
        ).messages;
        expect(result.map((message) => message.body)).toEqual([body]);
        expect(await left.acknowledge(queue, result[0]!.receipt_handle)).toBe(
          true,
        );
      }
    },
  );

  test("scope-local FIFO heads block delay/leases, while other groups and subscriptions progress", async () => {
    const { queue } = await left.ensureQueue("delayed-scope.fifo", {
      fifo_queue: true,
      content_based_deduplication: true,
    });
    await left.enqueue(queue, { body: "head", groupId: "g", delaySeconds: 10 });
    await left.enqueue(queue, { body: "tail", groupId: "g" });
    await left.enqueue(queue, { body: "other", groupId: "h" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "a",
      "earliest",
    );
    const { subscription: independent } = await left.subscriptions.ensure(
      queue,
      "b",
      "earliest",
    );
    expect(
      (
        await left.receive(queue, { subscription, maxMessages: 10 })
      ).messages.map((m) => m.body),
    ).toEqual(["other"]);
    now += 10001;
    const first = (await left.receive(queue, { subscription, maxMessages: 10 }))
      .messages;
    expect(first.map((m) => m.body)).toEqual(["head"]);
    expect((await right.receive(queue, { subscription })).messages).toEqual([]);
    expect(
      (
        await right.receive(queue, {
          subscription: independent,
          maxMessages: 10,
        })
      ).messages.map((m) => m.body),
    ).toEqual(["head", "other"]);
  });

  test("logical expiry and bounded pages advance without reviving expired history", async () => {
    const { queue } = await left.ensureQueue("expired-history", {
      message_retention_period_seconds: 60,
    });
    await left.enqueue(queue, { body: "expired" });
    now += 60001;
    await left.enqueue(queue, { body: "retained" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    expect(
      await left.subscriptions.expand(queue, subscription, { maxItems: 1 }),
    ).toEqual({ cursor: 1, copied: 0, pending: true });
    expect(
      (await right.receive(queue, { subscription })).messages.map(
        (m) => m.body,
      ),
    ).toEqual(["retained"]);
  });

  test("legacy history without eligibility refuses replay without advancing the cursor", async () => {
    const { queue } = await left.ensureQueue("legacy-history");
    const sent = await left.enqueue(queue, { body: "legacy" });
    await document.send(
      new UpdateCommand({
        TableName: tableName,
        Key: {
          pk: `v2#queue#${queue.name}#${queue.generation}`,
          sk: `a#${sent.sequence.padStart(16, "0")}`,
        },
        UpdateExpression: "REMOVE eligibleAt",
      }),
    );
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    await expect(left.receive(queue, { subscription })).rejects.toMatchObject({
      code: "LegacyHistory",
    });
    expect((await right.subscriptions.get(queue, "group"))?.cursor).toBe(0);
  });

  test.each([false, true])(
    "per-subscription DLQ transfer retains distinct copies (FIFO=%s)",
    async (fifo) => {
      const suffix = fifo ? ".fifo" : "";
      const configuration = {
        fifo_queue: fifo,
        content_based_deduplication: fifo,
      };
      const { queue: target } = await left.ensureQueue(
        `scope-dlq${suffix}`,
        configuration,
      );
      const { queue } = await left.ensureQueue(`scope-poison${suffix}`, {
        ...configuration,
        visibility_timeout_seconds: 1,
        redrive_policy: {
          dead_letter_target_arn: `arn:message-queue:queue:scope-dlq${suffix}`,
          max_receive_count: 1,
        },
      });
      await left.enqueue(queue, {
        body: "poison",
        ...(fifo ? { groupId: "g" } : {}),
      });
      const groups = await Promise.all(
        ["a", "b"].map((id) =>
          left.subscriptions.ensure(queue, id, "earliest"),
        ),
      );
      for (const { subscription } of groups)
        expect(
          (await left.receive(queue, { subscription })).messages,
        ).toHaveLength(1);
      now += 1001;
      for (const { subscription } of groups)
        expect((await right.receive(queue, { subscription })).messages).toEqual(
          [],
        );
      const dead = (await store().receive(target, { maxMessages: 10 }))
        .messages;
      if (fifo) {
        expect(await left.acknowledge(target, dead[0]!.receipt_handle)).toBe(
          true,
        );
        dead.push(
          ...(await store().receive(target, { maxMessages: 10 })).messages,
        );
      }
      expect(
        dead.map((m) => m.system_attributes.DeadLetterSubscriptionId).sort(),
      ).toEqual(["a", "b"]);
      expect(new Set(dead.map((m) => m.message_id)).size).toBe(2);
      expect((await left.receive(queue)).messages).toHaveLength(1);
    },
  );

  test("read-only inventory pins its boundary and reports legacy records without changing progress", async () => {
    const { queue } = await left.ensureQueue("history-inventory", {
      message_retention_period_seconds: 60,
    });
    await left.enqueue(queue, { body: "expired secret" });
    now += 60001;
    const legacy = await left.enqueue(queue, { body: "legacy secret" });
    await left.enqueue(queue, { body: "retained secret" });
    await document.send(
      new UpdateCommand({
        TableName: tableName,
        Key: {
          pk: `v2#queue#${queue.name}#${queue.generation}`,
          sk: `a#${legacy.sequence.padStart(16, "0")}`,
        },
        UpdateExpression: "REMOVE eligibleAt",
      }),
    );
    const readOnly = faultStore((command) => {
      if (command instanceof TransactWriteCommand)
        throw new Error("Inventory must never write");
    });
    const first = await readOnly.subscriptions.inventoryHistory(queue, {
      maxItems: 1,
    });
    expect(first).toEqual({
      queueGeneration: queue.generation,
      throughSequence: 3,
      cursor: 1,
      pending: true,
      retained: 0,
      expired: 1,
      missingEligibilitySequences: [],
    });
    await left.enqueue(queue, { body: "after snapshot" });
    const second = await readOnly.subscriptions.inventoryHistory(queue, {
      queueGeneration: first.queueGeneration,
      throughSequence: first.throughSequence,
      cursor: first.cursor,
    });
    expect(second).toEqual({
      queueGeneration: queue.generation,
      throughSequence: 3,
      cursor: 3,
      pending: false,
      retained: 2,
      expired: 0,
      missingEligibilitySequences: [2],
    });
    expect(JSON.stringify(second)).not.toContain("secret");
    expect(await left.subscriptions.get(queue, "group")).toBeNull();
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    await expect(
      left.subscriptions.expand(queue, subscription),
    ).rejects.toMatchObject({ code: "LegacyHistory" });
    expect((await left.subscriptions.get(queue, "group"))?.cursor).toBe(0);
    await expect(
      readOnly.subscriptions.inventoryHistory(queue, { cursor: 5 }),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    await expect(
      readOnly.subscriptions.inventoryHistory(queue, { maxItems: 101 }),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    await left.deleteQueue(queue);
    const { queue: replacement } = await left.ensureQueue(queue.name);
    await expect(
      readOnly.subscriptions.inventoryHistory(replacement, {
        queueGeneration: first.queueGeneration,
      }),
    ).rejects.toMatchObject({ code: "StaleQueue" });
  });

  test.each(["claim", "ack", "renew", "offset", "heartbeat"] as const)(
    "unsubscribe wins during %s and fences the replacement subscription",
    async (operation) => {
      const { queue } = await left.ensureQueue(`unsubscribe-${operation}`);
      await left.enqueue(queue, { body: "retained" });
      const { subscription } = await left.subscriptions.ensure(
        queue,
        "group",
        "earliest",
      );
      await left.subscriptions.expand(queue, subscription);
      const member = await left.subscriptions.join(
        queue,
        subscription,
        "worker",
      );
      const message =
        operation === "claim"
          ? undefined
          : (await left.receive(queue, { subscription })).messages[0]!;
      let raced = false;
      const delayed = faultStore(async (command) => {
        if (!raced && command instanceof TransactWriteCommand) {
          raced = true;
          expect(await right.subscriptions.remove(queue, subscription)).toBe(
            true,
          );
          await right.subscriptions.ensure(queue, "group", "latest");
        }
      });
      if (operation === "claim")
        expect(
          (await delayed.receive(queue, { subscription })).messages,
        ).toEqual([]);
      else if (operation === "ack")
        expect(await delayed.acknowledge(queue, message!.receipt_handle)).toBe(
          false,
        );
      else if (operation === "renew")
        expect(
          await delayed.renew(queue, message!.receipt_handle, 30),
        ).toBeNull();
      else if (operation === "offset")
        await expect(
          delayed.subscriptions.commitOffset(queue, subscription, member, 1),
        ).rejects.toMatchObject({ code: "StaleMember" });
      else
        await expect(
          delayed.subscriptions.heartbeat(queue, subscription, member),
        ).rejects.toMatchObject({ code: "StaleMember" });
      expect(raced).toBe(true);
      const current = (await right.subscriptions.get(queue, "group"))!;
      expect(current).toMatchObject({
        startPosition: "latest",
        cursor: 1,
        committedOffset: 1,
      });
      expect(current.generation).not.toBe(subscription.generation);
      expect(
        (await right.receive(queue, { subscription: current })).messages,
      ).toEqual([]);
    },
  );

  test("expiry during FIFO expansion cannot revive its head or block the retained tail", async () => {
    const { queue } = await left.ensureQueue("expiring-expansion.fifo", {
      fifo_queue: true,
      content_based_deduplication: true,
      message_retention_period_seconds: 60,
    });
    await left.enqueue(queue, { body: "expiring head", groupId: "g" });
    now += 10000;
    await left.enqueue(queue, { body: "retained tail", groupId: "g" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    let raced = false;
    const delayed = faultStore((command) => {
      if (!raced && expansion(command)) {
        raced = true;
        now += 50001;
      }
    });
    await delayed.subscriptions.expand(queue, subscription);
    const messages = (
      await right.receive(queue, { subscription, maxMessages: 10 })
    ).messages;
    expect(messages.map((message) => message.body)).toEqual(["retained tail"]);
    expect(await right.acknowledge(queue, messages[0]!.receipt_handle)).toBe(
      true,
    );
    expect((await left.receive(queue, { subscription })).messages).toEqual([]);
  });

  test("an unavailable DLQ retains the subscription copy and its original attempt", async () => {
    const { queue: originalTarget } = await left.ensureQueue(
      "missing-scope-destination",
    );
    const { queue } = await left.ensureQueue("missing-subscription-dlq", {
      visibility_timeout_seconds: 1,
      redrive_policy: {
        dead_letter_target_arn:
          "arn:message-queue:queue:missing-scope-destination",
        max_receive_count: 1,
      },
    });
    await left.enqueue(queue, { body: "poison" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    const initial = (await left.receive(queue, { subscription })).messages[0]!;
    await left.deleteQueue(originalTarget);
    now += 1001;
    await expect(right.receive(queue, { subscription })).rejects.toMatchObject({
      code: "DeadLetterUnavailable",
    });
    const { queue: destination } = await left.ensureQueue(
      "missing-scope-destination",
    );
    expect((await right.receive(queue, { subscription })).messages).toEqual([]);
    const dead = (await left.receive(destination)).messages[0]!;
    expect(dead.system_attributes.DeadLetterSourceMessageId).toBe(
      initial.message_id,
    );
    expect(dead.system_attributes.DeadLetterSubscriptionGeneration).toBe(
      subscription.generation,
    );
  });

  test("cancelled and malformed receive options cannot materialize a subscription", async () => {
    const { queue } = await left.ensureQueue("cancel-expansion");
    await left.enqueue(queue, { body: "retained" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    await expect(
      left.receive(queue, { subscription, signal: AbortSignal.abort() }),
    ).rejects.toThrow();
    await expect(
      left.receive(queue, { subscription, maxMessages: 0 }),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    await expect(
      left.receive(queue, {
        subscription,
        cursor: "d#default#0000000000000001",
      }),
    ).rejects.toMatchObject({ code: "InvalidParameterValue" });
    expect((await left.subscriptions.get(queue, "group"))?.cursor).toBe(0);
    expect((await left.receive(queue, { subscription })).messages).toHaveLength(
      1,
    );
  });

  test("large append bodies paginate without skipping history or duplicating transaction bodies", async () => {
    const { queue } = await left.ensureQueue("large-history");
    for (let index = 0; index < 6; index++)
      await left.enqueue(queue, { body: `${index}:` + "x".repeat(240000) });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    const first = await left.subscriptions.expand(queue, subscription);
    expect(first.pending).toBe(true); // Actual DynamoDB 1MB query boundary, before the 20-row limit.
    expect(first.cursor).toBeLessThan(6);
    const second = await right.subscriptions.expand(queue, subscription);
    expect(second).toMatchObject({ cursor: 6, pending: false });
    expect(first.copied + second.copied).toBe(6);
    const messages = (
      await right.receive(queue, { subscription, maxMessages: 10 })
    ).messages;
    expect(messages.map((message) => message.body.slice(0, 2))).toEqual([
      "0:",
      "1:",
      "2:",
      "3:",
      "4:",
      "5:",
    ]);
  });

  test("lost committed subscription DLQ response cannot duplicate an already consumed target", async () => {
    const { queue: target } = await left.ensureQueue("uncertain-scope-dlq");
    const { queue } = await left.ensureQueue("uncertain-scope-source", {
      visibility_timeout_seconds: 1,
      redrive_policy: {
        dead_letter_target_arn: `arn:message-queue:queue:${target.name}`,
        max_receive_count: 1,
      },
    });
    await left.enqueue(queue, { body: "poison" });
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    await left.receive(queue, { subscription });
    now += 1001;
    let lost = false;
    const uncertain = faultStore(
      () => {},
      (command) => {
        if (
          !lost &&
          command instanceof TransactWriteCommand &&
          command.input.TransactItems?.some(
            (item) =>
              item.Put?.Item?.systemAttributes
                ?.DeadLetterSubscriptionGeneration === subscription.generation,
          )
        ) {
          lost = true;
          throw new Error("Lost transfer response");
        }
      },
    );
    await expect(uncertain.receive(queue, { subscription })).rejects.toThrow(
      "Lost transfer response",
    );
    const dead = (await right.receive(target)).messages[0]!;
    expect(await right.acknowledge(target, dead.receipt_handle)).toBe(true);
    expect((await uncertain.receive(queue, { subscription })).messages).toEqual(
      [],
    );
    expect((await right.receive(target)).messages).toEqual([]);
  });

  test("queue recreation fences all previous subscription operations", async () => {
    const { queue } = await left.ensureQueue("replace-queue");
    const { subscription } = await left.subscriptions.ensure(
      queue,
      "group",
      "earliest",
    );
    await left.deleteQueue(queue);
    await left.ensureQueue(queue.name);
    await expect(
      right.subscriptions.join(queue, subscription, "old-worker"),
    ).rejects.toMatchObject({ code: "StaleSubscription" });
    await expect(
      right.subscriptions.expand(queue, subscription),
    ).rejects.toMatchObject({ code: "StaleQueue" });
    expect(await right.subscriptions.remove(queue, subscription)).toBe(false);
  });
});

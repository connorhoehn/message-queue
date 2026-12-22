import { randomUUID } from "node:crypto";
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
} from "@aws-sdk/client-dynamodb";
import {
  DynamoDBDocumentClient,
  PutCommand,
  ScanCommand,
} from "@aws-sdk/lib-dynamodb";
import { DdbDeliveryStore } from "../../src/storage/delivery/DdbDeliveryStore.js";
import {
  cleanupDeletedQueues,
  type DeletedQueueCleanupReport,
} from "../../src/storage/delivery/deletedQueueCleanup.js";
import { partition, type Key } from "../../src/storage/delivery/records.js";

const live = process.env.MQ_DDB_INTEGRATION === "1" ? describe : describe.skip;
live("cleanup of deleted ddb-v2 queues", () => {
  const endpoint = process.env.DYNAMODB_ENDPOINT ?? "http://127.0.0.1:8000";
  let tableName: string;
  let raw: DynamoDBClient;
  let client: DynamoDBDocumentClient;
  let store: DdbDeliveryStore;

  beforeEach(async () => {
    if (!["127.0.0.1", "localhost", "[::1]"].includes(new URL(endpoint).hostname))
      throw new Error("This test only accepts a loopback DynamoDB endpoint");
    tableName = `mq-cleanup-${randomUUID()}`;
    raw = new DynamoDBClient({
      endpoint,
      region: "us-east-1",
      credentials: { accessKeyId: "test", secretAccessKey: "test" },
    });
    client = DynamoDBDocumentClient.from(raw, {
      marshallOptions: { removeUndefinedValues: true },
    });
    await raw.send(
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
    store = new DdbDeliveryStore({ client, tableName });
  });
  afterEach(async () => {
    await raw.send(new DeleteTableCommand({ TableName: tableName }));
    raw.destroy();
  });

  const rows = async () => {
    const keys: Key[] = [];
    let cursor: Record<string, unknown> | undefined;
    do {
      const page = await client.send(
        new ScanCommand({
          TableName: tableName,
          ConsistentRead: true,
          ExclusiveStartKey: cursor,
        }),
      );
      keys.push(...((page.Items ?? []) as Key[]));
      cursor = page.LastEvaluatedKey;
    } while (cursor);
    return keys;
  };
  const filled = async (name: string, messages: number) => {
    const fifo = name.endsWith(".fifo");
    const { queue } = await store.ensureQueue(name, { fifo_queue: fifo });
    await store.subscriptions.ensure(queue, "reader", "earliest");
    for (let i = 0; i < messages; i++)
      await store.enqueue(queue, {
        body: `m${i}`,
        ...(fifo ? { groupId: `g${i % 3}`, dedupId: `d${i}` } : {}),
      });
    await store.receive(queue, { maxMessages: 2 });
    return queue;
  };
  const count = async (pk: string) =>
    (await rows()).filter((row) => row.pk === pk).length;
  const total = (report: DeletedQueueCleanupReport) =>
    report.queues.reduce((sum, queue) => sum + queue.rows, 0);

  test("a dry run counts, --apply removes, and live queues are untouched", async () => {
    const gone = await filled("gone", 60);
    const goneFifo = await filled("orders.fifo", 7);
    const kept = await filled("kept.fifo", 60);
    await store.deleteQueue(gone);
    await store.deleteQueue(goneFifo);
    // Same name, new generation: only the old partition goes.
    const recreated = await filled("orders.fifo", 5);
    const before = await rows();
    const left = [partition(gone), partition(goneFifo)];
    const doomed = before.filter(({ pk }) => left.includes(pk)).length;
    expect(doomed).toBeGreaterThan(120);

    const dry = await cleanupDeletedQueues({ client, tableName });
    expect(dry.next).toBeUndefined();
    expect(total(dry)).toBe(doomed);
    expect(dry.queues.map((queue) => queue.name).sort()).toEqual(
      [gone.name, goneFifo.name].sort(),
    );
    expect(await rows()).toEqual(before);

    expect(total(await cleanupDeletedQueues({ client, tableName, apply: true }))).toBe(doomed);
    expect(await rows()).toEqual(before.filter(({ pk }) => !left.includes(pk)));
    expect(total(await cleanupDeletedQueues({ client, tableName, apply: true }))).toBe(0);
    expect((await store.receive(recreated, { maxMessages: 1 })).messages).toHaveLength(1);
    expect((await store.receive(kept, { maxMessages: 1 })).messages).toHaveLength(1);
  }, 30000);

  test("leaves rows it does not recognise", async () => {
    const gone = await filled("gone", 2);
    await store.deleteQueue(gone);
    const strangers = [
      { pk: partition(gone), sk: "z#later-version" },
      { pk: "v2#queue#gone#not-a-generation", sk: "a#0000000000000001" },
      { pk: `v3#queue#gone#${randomUUID()}`, sk: "a#0000000000000001" },
      { pk: "queue#gone", sk: "msg#1#x" },
      // The queue's pointer was rewritten by a version with another schema.
      { pk: `v2#queue#future#${randomUUID()}`, sk: "a#0000000000000001" },
      { pk: "v2#queues", sk: "future", schemaVersion: 3 },
    ];
    for (const Item of strangers)
      await client.send(new PutCommand({ TableName: tableName, Item }));

    const report = await cleanupDeletedQueues({ client, tableName, apply: true });
    expect(report.queues.map((queue) => queue.name)).toEqual(["gone"]);
    expect(report.unrecognised).toBe(1);
    const key = ({ pk, sk }: Key) => `${pk} ${sk}`;
    expect((await rows()).map(key).sort()).toEqual(strangers.map(key).sort());
  }, 15000);

  test("stops at the row limit and continues from the reported position", async () => {
    const gone = await filled("gone", 20);
    await store.deleteQueue(gone);
    await filled("kept", 5);
    const doomed = await count(partition(gone));
    let removed = 0;
    let runs = 0;
    let from: Key | undefined;
    do {
      const report = await cleanupDeletedQueues({ client, tableName, apply: true, maxRows: 7, from });
      expect(report.read).toBeLessThanOrEqual(7);
      removed += total(report);
      from = report.next;
      runs++;
    } while (from && runs < 100);
    expect(from).toBeUndefined();
    expect(runs).toBeGreaterThan(2);
    expect(removed).toBe(doomed);
    expect(await count(partition(gone))).toBe(0);
  }, 15000);

  test("does not read the rest of a live partition", async () => {
    await filled("busy", 150);
    const all = (await rows()).length;
    const report = await cleanupDeletedQueues({ client, tableName });
    expect(report.next).toBeUndefined();
    expect(all).toBeGreaterThan(300);
    expect(report.read).toBeLessThan(150);
  }, 30000);

  test("a run cut short by a failure can be resumed from the last page", async () => {
    const gone = await filled("gone", 60);
    await store.deleteQueue(gone);
    const interrupt = new AbortController();
    let last: DeletedQueueCleanupReport | undefined;
    await expect(
      cleanupDeletedQueues({
        client,
        tableName,
        apply: true,
        signal: interrupt.signal,
        onPage: (report) => {
          last = report;
          interrupt.abort();
        },
      }),
    ).rejects.toThrow();
    expect(last?.next).toBeDefined();
    expect(await count(partition(gone))).toBeGreaterThan(0);
    await cleanupDeletedQueues({ client, tableName, apply: true, from: last?.next });
    expect(await count(partition(gone))).toBe(0);
  }, 15000);

  test("queues created, used and deleted during the run lose nothing", async () => {
    for (let i = 0; i < 3; i++) await store.deleteQueue(await filled(`old-${i}`, 20));
    let working = true;
    const sent: Array<{ queue: Awaited<ReturnType<typeof filled>>; messages: number }> = [];
    const traffic = (async () => {
      for (let i = 0; working || i < 5; i++) {
        const { queue } = await store.ensureQueue(`new-${i}`);
        for (let m = 0; m < 5; m++) await store.enqueue(queue, { body: "x" });
        sent.push({ queue, messages: 5 });
      }
    })();
    try {
      for (let i = 0; i < 5; i++)
        await cleanupDeletedQueues({ client, tableName, apply: true });
    } finally {
      working = false;
      await traffic;
    }
    for (const { queue, messages } of sent)
      expect((await store.inspect(queue)).ready).toBe(messages);
    expect((await rows()).filter(({ pk }) => pk.includes("#old-"))).toEqual([]);
  }, 60000);
});

import { randomUUID } from "node:crypto";
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
} from "@aws-sdk/client-dynamodb";
import {
  DynamoDBDocumentClient,
  PutCommand,
  QueryCommand,
} from "@aws-sdk/lib-dynamodb";
import { DdbMessageStore } from "../../src/storage/DdbMessageStore.js";
import { QueueService } from "../../src/services/QueueService.js";
import { DdbDeliveryStore } from "../../src/storage/delivery/DdbDeliveryStore.js";
import {
  importLegacy,
  reverseTransfer,
  type TransferOptions,
} from "../../src/storage/delivery/migration/legacyTransfer.js";

// Opt in explicitly, like the v2 store suite. Legacy rows are written by the
// legacy QueueService itself; only UUID-owned tables are created and deleted.
const live = process.env.MQ_DDB_INTEGRATION === "1" ? describe : describe.skip;
live("legacy <-> ddb-v2 transfer against DynamoDB Local", () => {
  const endpoint = process.env.DYNAMODB_ENDPOINT ?? "http://127.0.0.1:8000";
  const tables: string[] = [];
  const raw = new DynamoDBClient({
    endpoint,
    region: "us-east-1",
    credentials: { accessKeyId: "test", secretAccessKey: "test" },
  });
  const document = DynamoDBDocumentClient.from(raw, {
    marshallOptions: { removeUndefinedValues: true },
  });

  beforeAll(() => {
    const address = new URL(endpoint);
    if (!["127.0.0.1", "localhost", "[::1]"].includes(address.hostname))
      throw new Error("This test only accepts a loopback DynamoDB endpoint");
  });
  afterAll(async () => {
    for (const TableName of tables)
      await raw.send(new DeleteTableCommand({ TableName })).catch(() => undefined);
    raw.destroy();
  });

  async function environment() {
    const legacyTable = `mq-legacy-${randomUUID()}`;
    const deliveryTable = `mq-v2-${randomUUID()}`;
    tables.push(legacyTable, deliveryTable);
    await raw.send(
      new CreateTableCommand({
        TableName: deliveryTable,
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
    const legacyBroker = async () => {
      const store = new DdbMessageStore({ tableName: legacyTable, endpoint, autoCreateTable: true });
      await store.init();
      const service = new QueueService({ messageStore: store });
      await service.hydrateFromStore();
      return {
        service,
        store,
        stop: async () => {
          await service.shutdownAll();
          await store.shutdown();
        },
      };
    };
    const store = new DdbDeliveryStore({ client: document, tableName: deliveryTable });
    const options = (extra: Partial<TransferOptions> = {}): TransferOptions => ({
      legacy: { client: document, tableName: legacyTable },
      delivery: { client: document, tableName: deliveryTable, store },
      ...extra,
    });
    const legacyRows = async (queue: string) =>
      (
        await document.send(
          new QueryCommand({
            TableName: legacyTable,
            ConsistentRead: true,
            KeyConditionExpression: "pk = :pk AND begins_with(sk, :msg)",
            ExpressionAttributeValues: { ":pk": `queue#${queue}`, ":msg": "msg#" },
          }),
        )
      ).Items ?? [];
    return { legacyTable, deliveryTable, legacyBroker, store, options, legacyRows };
  }

  test("imports a stopped legacy fleet once, keeping ids, bodies, attributes, order and dead-letter policy", async () => {
    const env = await environment();
    const broker = await env.legacyBroker();
    await broker.service.createQueue({ queue_name: "orders-dlq", configuration: {} });
    await broker.service.createQueue({
      queue_name: "orders",
      configuration: {
        visibility_timeout_seconds: 45,
        redrive_policy: { dead_letter_target_arn: "arn:message-queue:queue:orders-dlq", max_receive_count: 3 },
      },
    });
    await broker.service.createQueue({
      queue_name: "jobs.fifo",
      configuration: { fifo_queue: true },
    });
    const large = JSON.stringify({ blob: "x".repeat(20000) });
    const sent = [
      await broker.service.sendMessage({ queue_name: "orders", message_body: "first" }),
      await broker.service.sendMessage({
        queue_name: "orders",
        message_body: "second",
        message_attributes: { tenant: { data_type: "String", string_value: "acme" } },
      }),
      await broker.service.sendMessage({
        queue_name: "orders",
        message_body: large,
        message_attributes: { EnableCompression: { data_type: "String", string_value: "1" } },
      }),
    ];
    const fifo = [];
    for (const [group, body] of [["g1", "g1-a"], ["g2", "g2-a"], ["g1", "g1-b"]])
      fifo.push(await broker.service.sendMessage({
        queue_name: "jobs.fifo",
        message_body: body,
        message_group_id: group,
        message_deduplication_id: body,
      }));
    await broker.stop();
    // The legacy row really holds the compressed form.
    const stored = (await env.legacyRows("orders")).find((row) => row.id === sent[2].message_id)!;
    expect(JSON.parse(String(stored.envelope)).body.system_attributes.Compressed).toBe("true");

    const plan = await importLegacy(env.options());
    expect(plan).toMatchObject({ mode: "dry-run", ok: true, legacyChanged: [] });
    expect(Object.fromEntries(plan.queues.map((q) => [q.queue, q.importable]))).toEqual({
      "orders-dlq": 0,
      orders: 3,
      "jobs.fifo": 3,
    });
    expect(await env.store.listQueues()).toEqual([]);

    const report = await importLegacy(env.options(), { apply: true });
    expect(report.ok).toBe(true);
    // The dead-letter target exists before its source.
    const order = report.queues.map((q) => q.queue);
    expect(order.indexOf("orders-dlq")).toBeLessThan(order.indexOf("orders"));
    expect(report.queues.find((q) => q.queue === "orders")).toMatchObject({
      imported: 3,
      verified: true,
      v2: { created: true, ledger: 3, nextSequence: 3, ready: 3, inFlight: 0, delayed: 0 },
    });

    const orders = (await env.store.getQueue("orders"))!;
    expect(orders.configuration.visibility_timeout_seconds).toBe(45);
    expect(orders.configuration.redrive_policy?.max_receive_count).toBe(3);
    const received = (await env.store.receive(orders, { maxMessages: 10 })).messages;
    expect(received.map((m) => m.message_id)).toEqual(sent.map((s) => s.message_id));
    expect(received.map((m) => m.body)).toEqual(["first", "second", large]);
    expect(received[1].attributes).toEqual({ tenant: "acme" });
    expect(received[2].system_attributes.Compressed).toBeUndefined();

    const jobs = (await env.store.getQueue("jobs.fifo"))!;
    const heads = (await env.store.receive(jobs, { maxMessages: 10 })).messages;
    expect(heads.map((m) => m.body).sort()).toEqual(["g1-a", "g2-a"]);
    for (const head of heads) await env.store.acknowledge(jobs, head.receipt_handle);
    expect((await env.store.receive(jobs, { maxMessages: 10 })).messages.map((m) => m.body)).toEqual(["g1-b"]);

    // A rerun carries nothing twice, and legacy rows were never removed.
    for (const message of received) await env.store.acknowledge(orders, message.receipt_handle);
    const again = await importLegacy(env.options(), { apply: true, acceptLiveAttempts: false });
    const rerun = again.queues.find((q) => q.queue === "orders")!;
    expect(rerun).toMatchObject({ imported: 0, alreadyImported: 3 });
    // Verification refuses the v2-side count once consumers have run.
    expect(rerun.failures).toEqual(["v2 holds 0 live message(s), legacy 3"]);
    expect(await env.legacyRows("orders")).toHaveLength(3);
  });

  test("refuses live legacy attempts, conflicting v2 writes and a writer that is still running", async () => {
    const env = await environment();
    const broker = await env.legacyBroker();
    for (const name of ["leased", "busy", "moving"])
      await broker.service.createQueue({ queue_name: name, configuration: {} });
    for (const name of ["leased", "busy", "moving"])
      await broker.service.sendMessage({ queue_name: name, message_body: `${name}-1` });
    await broker.stop();
    await document.send(new PutCommand({
      TableName: env.legacyTable,
      Item: { pk: "queue#leased", sk: "lease#r-1", messageId: "m", claimedBy: "w", claimedUntilMs: Date.now() + 60_000 },
    }));
    const { queue: busy } = await env.store.ensureQueue("busy");
    await env.store.enqueue(busy, { body: "written by a v2 broker" });

    const report = await importLegacy(env.options({ queues: ["leased", "busy"] }), { apply: true });
    expect(report.ok).toBe(false);
    expect(Object.fromEntries(report.queues.map((q) => [q.queue, q.refused]))).toEqual({
      leased: "live-attempts",
      busy: "v2-has-other-writes",
    });
    const accepted = await importLegacy(env.options({ queues: ["leased"] }), { apply: true, acceptLiveAttempts: true });
    expect(accepted.ok).toBe(true);

    // A legacy broker writing during the run is detected from its own rows.
    let injected = false;
    const watched = new Proxy(document, {
      get(target, property) {
        if (property !== "send") return Reflect.get(target, property);
        return async (command: Parameters<typeof document.send>[0]) => {
          const result = await target.send(command);
          if (!injected && command instanceof QueryCommand
            && command.input.ExpressionAttributeValues?.[":pk"] === "queue#moving") {
            injected = true;
            const late = await env.legacyBroker();
            await late.service.sendMessage({ queue_name: "moving", message_body: "late" });
            await late.stop();
          }
          return result;
        };
      },
    });
    const raced = await importLegacy(
      { ...env.options({ queues: ["moving"] }), legacy: { client: watched, tableName: env.legacyTable } },
      { apply: true },
    );
    expect(raced).toMatchObject({ ok: false, legacyChanged: ["moving"] });
  });

  test("leaves expired legacy messages behind", async () => {
    const env = await environment();
    const broker = await env.legacyBroker();
    await broker.service.createQueue({ queue_name: "short", configuration: { message_retention_period_seconds: 60 } });
    await broker.service.sendMessage({ queue_name: "short", message_body: "stale" });
    await broker.stop();
    const report = await importLegacy(env.options({ now: () => Date.now() + 61_000 }), { apply: true });
    expect(report.queues[0]).toMatchObject({ expired: 1, importable: 0, imported: 0, verified: true });
  });

  test("a reverse transfer leaves legacy holding exactly what v2 had not delivered", async () => {
    const env = await environment();
    const broker = await env.legacyBroker();
    await broker.service.createQueue({ queue_name: "work", configuration: {} });
    const one = await broker.service.sendMessage({ queue_name: "work", message_body: "one" });
    const two = await broker.service.sendMessage({ queue_name: "work", message_body: "two" });
    await broker.stop();
    expect((await importLegacy(env.options(), { apply: true })).ok).toBe(true);

    // v2 serves: "one" is acknowledged, "three" arrives, "later" is delayed.
    const work = (await env.store.getQueue("work"))!;
    const first = (await env.store.receive(work, { maxMessages: 1 })).messages[0];
    expect(first.message_id).toBe(one.message_id);
    await env.store.acknowledge(work, first.receipt_handle);
    await env.store.enqueue(work, { body: "three", attributes: { kind: "new" } });
    const { queue: fresh } = await env.store.ensureQueue("created-after-cutover");
    await env.store.enqueue(fresh, { body: "only in v2" });
    await env.store.enqueue(work, { body: "later", delaySeconds: 600 });

    const refused = await reverseTransfer(env.options(), { apply: true });
    expect(refused.queues.find((q) => q.queue === "work")).toMatchObject({ refused: "delay-would-be-lost", delayed: 1 });
    expect(refused.ok).toBe(false);
    // Nothing was written, not even for the queue that was not refused.
    expect(await env.legacyRows("work")).toHaveLength(2);
    expect(await env.legacyRows("created-after-cutover")).toHaveLength(0);

    const plan = await reverseTransfer(env.options(), { acceptDelayLoss: true });
    expect(plan.queues.find((q) => q.queue === "work")).toMatchObject({ pending: 3, restore: 2, remove: 1, legacyOnly: 0 });
    const report = await reverseTransfer(env.options(), { apply: true, acceptDelayLoss: true });
    expect(report.ok).toBe(true);
    expect(report.queues.find((q) => q.queue === "created-after-cutover")).toMatchObject({ configurationRestored: true, verified: true });

    // The legacy broker boots from the rows and delivers v2's pending set.
    const back = await env.legacyBroker();
    try {
      const bodies: string[] = [];
      for (let i = 0; i < 4 && bodies.length < 3; i++) {
        const page = await back.service.receiveMessage({ queue_name: "work", max_number_of_messages: 10 });
        bodies.push(...page.messages.map((m) => m.body));
      }
      expect(bodies.sort()).toEqual(["later", "three", "two"]);
      const page = await back.service.receiveMessage({ queue_name: "created-after-cutover", max_number_of_messages: 10 });
      expect(page.messages.map((m) => m.body)).toEqual(["only in v2"]);
      expect((await env.legacyRows("work")).map((row) => row.id)).toContain(two.message_id);
    } finally {
      await back.stop();
    }
  });
});

// test/integration/managed-nosql-smoke.test.ts
//
// Phase-3 / Decision-D2 smoke test: validate that message-queue's
// existing `Ddb*Store` adapters work UNCHANGED when DYNAMODB_ENDPOINT
// points at a `managed-nosql-store@v0.12.0` instance.
//
// The premise being smoke-tested:
//   - MQ's five Ddb*Store.ts files use `@aws-sdk/client-dynamodb`.
//   - managed-nosql-store implements the same wire protocol on :8000.
//   - Therefore, swapping endpoints should be transparent.
//
// Env-var contract (ALL must be set to actually run; otherwise the
// suite skips with a console message and 0 failed assertions):
//
//   MQ_MNS_SMOKE=true                 <- master gate; default-unset = skip
//   MQ_MNS_ENDPOINT=http://localhost:8000   <- MNS DynamoDB-compat endpoint
//                                             (default: http://localhost:8000)
//   MESSAGE_QUEUE_STORE=ddb           <- pick the DDB-backed adapter
//   MESSAGE_QUEUE_TABLE=mq-smoke      <- isolated table name for the run
//
// The suite intentionally exercises the full lifecycle indirectly via
// the public QueueService surface (NOT a duplicate of ddb-store.test.ts):
//   1. createQueue against DDB-backed stores
//   2. sendMessageBatch x 10
//   3. receive 10 + delete 10
//   4. approximateMessageCount == 0  (no leaked rows)
//   5. listDlqRecords == []          (no spurious DLQ entries)
//   6. deleteQueue + assert config + payload rows cleaned up.

import {
  DynamoDBClient,
  DeleteTableCommand,
  ListTablesCommand,
} from '@aws-sdk/client-dynamodb';
import { DdbDlqStore } from '../../src/storage/DdbDlqStore.js';
import { DdbMessageStore } from '../../src/storage/DdbMessageStore.js';
import { QueueService } from '../../src/services/QueueService.js';

const SMOKE_ENABLED = process.env.MQ_MNS_SMOKE === 'true';
const MNS_ENDPOINT = process.env.MQ_MNS_ENDPOINT ?? 'http://localhost:8000';
const SMOKE_TABLE =
  process.env.MESSAGE_QUEUE_TABLE ??
  `mq-smoke-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;

const describeOrSkip = SMOKE_ENABLED ? describe : describe.skip;

if (!SMOKE_ENABLED) {
  // eslint-disable-next-line no-console -- intentional one-liner for operators
  console.warn(
    '[managed-nosql-smoke] MQ_MNS_SMOKE!=true — skipping managed-nosql-store smoke suite. ' +
      'Boot `docker compose -f docker-compose.smoke.yml up -d` and re-run with MQ_MNS_SMOKE=true.',
  );
}

describeOrSkip('managed-nosql-store smoke (Phase 3 D2)', () => {
  const QUEUE = 'mns-smoke-queue';
  const MSG_COUNT = 10;

  let svc: QueueService;
  let store: DdbMessageStore;
  let dlqStore: DdbDlqStore;
  let adminClient: DynamoDBClient;

  beforeAll(async () => {
    // Force the env contract so the Ddb* stores resolve their config
    // from process.env exactly the way the production server does.
    process.env.MESSAGE_QUEUE_STORE = 'ddb';
    process.env.MESSAGE_QUEUE_TABLE = SMOKE_TABLE;
    process.env.DYNAMODB_ENDPOINT = MNS_ENDPOINT;
    process.env.AWS_REGION = process.env.AWS_REGION ?? 'us-east-1';
    process.env.AWS_ACCESS_KEY_ID = process.env.AWS_ACCESS_KEY_ID ?? 'test';
    process.env.AWS_SECRET_ACCESS_KEY =
      process.env.AWS_SECRET_ACCESS_KEY ?? 'test';

    store = new DdbMessageStore({
      tableName: SMOKE_TABLE,
      endpoint: MNS_ENDPOINT,
      region: 'us-east-1',
      autoCreateTable: true,
    });
    await store.init();

    dlqStore = new DdbDlqStore({
      tableName: SMOKE_TABLE,
      endpoint: MNS_ENDPOINT,
      region: 'us-east-1',
    });
    await dlqStore.init();

    svc = new QueueService({ messageStore: store, dlqStore });
    await svc.hydrateFromStore();

    adminClient = new DynamoDBClient({
      region: 'us-east-1',
      endpoint: MNS_ENDPOINT,
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
    });
  }, 30_000);

  afterAll(async () => {
    try {
      await svc?.shutdownAll();
    } catch {
      // best-effort
    }
    try {
      await store?.shutdown();
    } catch {
      // best-effort
    }
    try {
      await dlqStore?.shutdown();
    } catch {
      // best-effort
    }
    try {
      await adminClient?.send(new DeleteTableCommand({ TableName: SMOKE_TABLE }));
    } catch {
      // best-effort — table may already be gone
    } finally {
      adminClient?.destroy();
    }
  }, 30_000);

  test('managed-nosql-store responds to ListTables', async () => {
    const res = await adminClient.send(new ListTablesCommand({}));
    // We don't care WHAT tables exist — only that the endpoint speaks DDB.
    expect(Array.isArray(res.TableNames)).toBe(true);
  });

  test('full ddb-backed lifecycle: 10 sent, 10 received, 10 deleted, 0 leaks', async () => {
    await svc.createQueue({
      queue_name: QUEUE,
      configuration: { message_retention_period_seconds: 3600 },
    });

    const sendRes = await svc.sendMessageBatch({
      queue_name: QUEUE,
      entries: Array.from({ length: MSG_COUNT }, (_, i) => ({
        id: `m${i}`,
        message_body: `payload-${i}`,
      })),
    });
    expect(sendRes.successful).toHaveLength(MSG_COUNT);
    expect(sendRes.failed).toHaveLength(0);

    const persisted = await store.approximateMessageCount(QUEUE);
    expect(persisted).toBeGreaterThanOrEqual(MSG_COUNT);

    const collected: string[] = [];
    // Drain in small chunks; MQ caps receive batch at 10 but we keep the
    // loop generic in case future config tightens it.
    while (collected.length < MSG_COUNT) {
      const recv = await svc.receiveMessage({
        queue_name: QUEUE,
        max_number_of_messages: MSG_COUNT - collected.length,
      });
      if (recv.messages.length === 0) break;
      for (const m of recv.messages) {
        collected.push(m.body);
        await svc.deleteMessage({
          queue_name: QUEUE,
          receipt_handle: m.receipt_handle,
        });
      }
    }
    expect(collected).toHaveLength(MSG_COUNT);

    const remaining = await store.approximateMessageCount(QUEUE);
    expect(remaining).toBe(0);

    const dlqRows = await dlqStore.listDlqRecords(QUEUE, { limit: 10 });
    expect(dlqRows).toEqual([]);
  }, 60_000);

  test('deleteQueue cleans up both config + any residual rows', async () => {
    await svc.deleteQueue({ queue_name: QUEUE });
    expect(await store.getQueueConfig(QUEUE)).toBeNull();
    expect(await store.approximateMessageCount(QUEUE)).toBe(0);
  });
});

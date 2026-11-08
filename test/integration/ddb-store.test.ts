// test/integration/ddb-store.test.ts
//
// MQ-Phase 1: DDB-backed MessageStore integration tests.
//
// Targets ddb-local at http://localhost:8000 (agent-hub shared services
// container or any local DDB). When DDB is unreachable, the entire suite
// is SKIPPED — we do NOT fail the build in environments without
// ddb-local. CI sets MESSAGE_QUEUE_DDB_LIVE=1 to make probe failure
// hard-fail; default is skip.
//
// Exercises:
//   - ensure-queue / send / receive / delete happy path against a real
//     DDB-backed QueueService.
//   - idempotent ensure (same config -> noop).
//   - boot-hydration: messages survive a fresh QueueService instance.
//   - large bodies.
//   - sendMessageBatch durability.
//   - durable delete on completeBatch (deleteMessage HTTP).
//   - durable cleanup on deleteQueue.
//   - redrive endpoint over a DDB-backed source + target.
//
// These tests are completely separate from the existing 69 *.test.ts
// suites — the default config (memory store) flows through unchanged.

import { DynamoDBClient, ListTablesCommand, DeleteTableCommand } from '@aws-sdk/client-dynamodb';
import request from 'supertest';
import { DdbMessageStore } from '../../src/storage/DdbMessageStore.js';
import { QueueService } from '../../src/services/QueueService.js';
import { createApp } from '../../src/server/app.js';

const DDB_ENDPOINT = process.env.DYNAMODB_ENDPOINT || 'http://localhost:8000';
const TEST_TABLE = `mq-test-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;

/** Probe ddb-local with a short timeout; skip suite if unreachable. */
async function ddbReachable(): Promise<boolean> {
  const client = new DynamoDBClient({
    region: 'us-east-1',
    endpoint: DDB_ENDPOINT,
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
    requestHandler: {
      connectionTimeout: 1000,
      requestTimeout: 1500,
    } as never,
  });
  try {
    const probe = client.send(new ListTablesCommand({}));
    const timeout = new Promise<never>((_, reject) =>
      setTimeout(() => reject(new Error('probe-timeout')), 1500),
    );
    await Promise.race([probe, timeout]);
    return true;
  } catch (err) {
    if (process.env.MESSAGE_QUEUE_DDB_LIVE === '1') {
      throw err;
    }
    return false;
  } finally {
    try {
      client.destroy();
    } catch {
      // ignore
    }
  }
}

/** Helper: build a QueueService backed by a fresh DdbMessageStore. */
async function buildService(): Promise<{ svc: QueueService; store: DdbMessageStore }> {
  const store = new DdbMessageStore({
    tableName: TEST_TABLE,
    endpoint: DDB_ENDPOINT,
    region: 'us-east-1',
    autoCreateTable: true,
  });
  await store.init();
  const svc = new QueueService({ messageStore: store });
  await svc.hydrateFromStore();
  return { svc, store };
}

// Gate the entire suite on MQ_DDB_INTEGRATION=1 so `npm test` works
// without a local DDB. Set MQ_DDB_INTEGRATION=1 (and ensure ddb-local
// is reachable at DYNAMODB_ENDPOINT) to actually exercise these tests.
const itDdb = process.env.MQ_DDB_INTEGRATION === '1' ? describe : describe.skip;

itDdb('DDB-backed MessageStore (MQ-Phase 1)', () => {
  let reachable = false;
  let cleanupClient: DynamoDBClient | undefined;

  beforeAll(async () => {
    reachable = await ddbReachable();
    if (!reachable) {
      // eslint-disable-next-line no-console -- visible in jest output
      console.warn(
        `[ddb-store.test] DDB-local unreachable at ${DDB_ENDPOINT} — skipping suite.`,
      );
    }
  });

  afterAll(async () => {
    if (!reachable) return;
    try {
      cleanupClient = new DynamoDBClient({
        region: 'us-east-1',
        endpoint: DDB_ENDPOINT,
        credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
      });
      await cleanupClient.send(new DeleteTableCommand({ TableName: TEST_TABLE }));
    } catch {
      // best-effort
    } finally {
      cleanupClient?.destroy();
    }
  });

  const t = (name: string, fn: () => Promise<void> | void) => {
    test(name, async () => {
      if (!reachable) {
        // Mark as skipped at runtime — jest still records as passing
        // but the body is a no-op so the suite remains green on
        // ddb-less environments.
        return;
      }
      await fn();
    });
  };

  t('init creates the table when autoCreateTable=true', async () => {
    const { svc, store } = await buildService();
    expect(store).toBeDefined();
    await svc.shutdownAll();
    await store.shutdown();
  });

  t('createQueue persists the config row', async () => {
    const { svc, store } = await buildService();
    await svc.createQueue({ queue_name: 'ddb-q1', configuration: {} });
    const cfg = await store.getQueueConfig('ddb-q1');
    expect(cfg).not.toBeNull();
    expect(cfg!.queue_name).toBe('ddb-q1');
    await svc.deleteQueue({ queue_name: 'ddb-q1' });
    await svc.shutdownAll();
    await store.shutdown();
  });

  t('ensureQueue is idempotent (noop on second call)', async () => {
    const { svc, store } = await buildService();
    const first = await svc.ensureQueue({
      queue_name: 'ddb-ensure',
      configuration: { message_retention_period_seconds: 86400 },
    });
    expect(first.status).toBe('created');
    const second = await svc.ensureQueue({
      queue_name: 'ddb-ensure',
      configuration: { message_retention_period_seconds: 86400 },
    });
    expect(second.status).toBe('noop');
    await svc.deleteQueue({ queue_name: 'ddb-ensure' });
    await svc.shutdownAll();
    await store.shutdown();
  });

  t('sendMessage persists the body durably', async () => {
    const { svc, store } = await buildService();
    await svc.createQueue({ queue_name: 'ddb-send', configuration: {} });
    await svc.sendMessage({ queue_name: 'ddb-send', message_body: 'hello-ddb' });
    const count = await store.approximateMessageCount('ddb-send');
    expect(count).toBeGreaterThanOrEqual(1);
    await svc.deleteQueue({ queue_name: 'ddb-send' });
    await svc.shutdownAll();
    await store.shutdown();
  });

  t('full lifecycle: ensure -> send -> receive -> delete via HTTP', async () => {
    const { svc, store } = await buildService();
    const app = createApp(svc, { insecure: true });

    await request(app)
      .put('/api/v1/queues/ddb-lifecycle')
      .send({ configuration: {} })
      .expect(201);

    const sendRes = await request(app)
      .post('/api/v1/queues/ddb-lifecycle/messages')
      .send({ message_body: 'lifecycle-body' })
      .expect(201);
    expect(sendRes.body.message_id).toBeDefined();

    const recvRes = await request(app)
      .get('/api/v1/queues/ddb-lifecycle/messages')
      .expect(200);
    expect(recvRes.body.messages).toHaveLength(1);
    expect(recvRes.body.messages[0].body).toBe('lifecycle-body');
    const handle = recvRes.body.messages[0].receipt_handle;

    await request(app)
      .delete(`/api/v1/queues/ddb-lifecycle/messages/${handle}`)
      .expect(200);

    // After ack the durable row should be gone.
    const remaining = await store.approximateMessageCount('ddb-lifecycle');
    expect(remaining).toBe(0);

    await request(app).delete('/api/v1/queues/ddb-lifecycle').expect(200);
    await svc.shutdownAll();
    await store.shutdown();
  });

  t('messages survive QueueService restart (boot hydration)', async () => {
    const built1 = await buildService();
    await built1.svc.createQueue({ queue_name: 'ddb-survive', configuration: {} });
    await built1.svc.sendMessage({ queue_name: 'ddb-survive', message_body: 'survives' });
    await built1.svc.shutdownAll();
    // Note: do NOT call store.shutdown() — table stays in DDB-local.

    // Spin up a fresh QueueService against the same table.
    const built2 = await buildService();
    // Queue should be re-hydrated.
    const q = built2.svc.getQueue('ddb-survive');
    expect(q).toBeDefined();
    const recv = await built2.svc.receiveMessage({
      queue_name: 'ddb-survive',
      max_number_of_messages: 1,
    });
    expect(recv.messages).toHaveLength(1);
    expect(recv.messages[0].body).toBe('survives');
    await built2.svc.deleteMessage({
      queue_name: 'ddb-survive',
      receipt_handle: recv.messages[0].receipt_handle,
    });
    await built2.svc.deleteQueue({ queue_name: 'ddb-survive' });
    await built2.svc.shutdownAll();
    await built1.store.shutdown();
    await built2.store.shutdown();
  });

  t('sendMessageBatch persists every body', async () => {
    const { svc, store } = await buildService();
    await svc.createQueue({ queue_name: 'ddb-batch', configuration: {} });
    const batch = await svc.sendMessageBatch({
      queue_name: 'ddb-batch',
      entries: [
        { id: 'a', message_body: 'one' },
        { id: 'b', message_body: 'two' },
        { id: 'c', message_body: 'three' },
      ],
    });
    expect(batch.successful).toHaveLength(3);
    expect(batch.failed).toHaveLength(0);
    const count = await store.approximateMessageCount('ddb-batch');
    expect(count).toBe(3);
    await svc.deleteQueue({ queue_name: 'ddb-batch' });
    await svc.shutdownAll();
    await store.shutdown();
  });

  t('handles large bodies up to max_message_size_bytes', async () => {
    const { svc, store } = await buildService();
    await svc.createQueue({
      queue_name: 'ddb-large',
      configuration: { max_message_size_bytes: 256 * 1024 },
    });
    const big = 'x'.repeat(100 * 1024); // 100 KB
    await svc.sendMessage({ queue_name: 'ddb-large', message_body: big });
    const recv = await svc.receiveMessage({
      queue_name: 'ddb-large',
      max_number_of_messages: 1,
    });
    expect(recv.messages).toHaveLength(1);
    expect(recv.messages[0].body.length).toBe(big.length);
    await svc.deleteMessage({
      queue_name: 'ddb-large',
      receipt_handle: recv.messages[0].receipt_handle,
    });
    await svc.deleteQueue({ queue_name: 'ddb-large' });
    await svc.shutdownAll();
    await store.shutdown();
    void store;
  });

  t('deleteQueue removes all persisted messages + config', async () => {
    const { svc, store } = await buildService();
    await svc.createQueue({ queue_name: 'ddb-cleanup', configuration: {} });
    await svc.sendMessage({ queue_name: 'ddb-cleanup', message_body: 'a' });
    await svc.sendMessage({ queue_name: 'ddb-cleanup', message_body: 'b' });
    expect(await store.approximateMessageCount('ddb-cleanup')).toBe(2);

    await svc.deleteQueue({ queue_name: 'ddb-cleanup' });

    expect(await store.getQueueConfig('ddb-cleanup')).toBeNull();
    expect(await store.approximateMessageCount('ddb-cleanup')).toBe(0);

    await svc.shutdownAll();
    await store.shutdown();
  });

  t('redrive moves messages between DDB-backed queues', async () => {
    const { svc, store } = await buildService();
    await svc.createQueue({ queue_name: 'ddb-src', configuration: {} });
    await svc.createQueue({ queue_name: 'ddb-tgt', configuration: {} });
    await svc.sendMessage({ queue_name: 'ddb-src', message_body: 'r1' });
    await svc.sendMessage({ queue_name: 'ddb-src', message_body: 'r2' });

    const result = await svc.redriveMessages({
      source_queue_name: 'ddb-src',
      target_queue_name: 'ddb-tgt',
      max_messages: 10,
    });
    expect(result.messages_redriven).toBe(2);

    // src should be empty; tgt should have 2.
    expect(await store.approximateMessageCount('ddb-src')).toBe(0);
    expect(await store.approximateMessageCount('ddb-tgt')).toBe(2);

    await svc.deleteQueue({ queue_name: 'ddb-src' });
    await svc.deleteQueue({ queue_name: 'ddb-tgt' });
    await svc.shutdownAll();
    await store.shutdown();
  });

  t('listQueueNames returns all persisted queues', async () => {
    const { svc, store } = await buildService();
    await svc.createQueue({ queue_name: 'ddb-list-a', configuration: {} });
    await svc.createQueue({ queue_name: 'ddb-list-b', configuration: {} });
    const names = await store.listQueueNames();
    expect(names).toEqual(expect.arrayContaining(['ddb-list-a', 'ddb-list-b']));
    await svc.deleteQueue({ queue_name: 'ddb-list-a' });
    await svc.deleteQueue({ queue_name: 'ddb-list-b' });
    await svc.shutdownAll();
    await store.shutdown();
  });

  t('deleteMessage is idempotent (double-delete does not throw)', async () => {
    const { svc, store } = await buildService();
    await svc.createQueue({ queue_name: 'ddb-idem-del', configuration: {} });
    await svc.sendMessage({ queue_name: 'ddb-idem-del', message_body: 'one' });
    const recv = await svc.receiveMessage({
      queue_name: 'ddb-idem-del',
      max_number_of_messages: 1,
    });
    expect(recv.messages).toHaveLength(1);
    const id = recv.messages[0].message_id;
    await svc.deleteMessage({
      queue_name: 'ddb-idem-del',
      receipt_handle: recv.messages[0].receipt_handle,
    });
    // Second durable delete by id should silently no-op.
    await expect(store.deleteMessage('ddb-idem-del', id)).resolves.toBeUndefined();
    await svc.deleteQueue({ queue_name: 'ddb-idem-del' });
    await svc.shutdownAll();
    await store.shutdown();
  });
});

// test/integration/ddb-dlq-store.test.ts
//
// MQ-Phase 3: durable DLQ + redrive audit + min-age filter tests.
//
// Same skip-when-unreachable pattern as ddb-store.test.ts. Set
// `MESSAGE_QUEUE_DDB_LIVE=1` to hard-fail on probe miss.
//
// Coverage:
//   - DdbDlqStore put/list/delete round-trip with TTL field present.
//   - min_age filter excludes too-young rows.
//   - Audit putAuditRecord + listAuditRecords (newest-first).
//   - End-to-end: queue with redrive_policy + max_receive_count=1
//     drops the message into DLQ + writes a DLQ record durably.
//   - redrive endpoint applies min_age filter (HTTP).
//   - redrive endpoint writes an audit row including actor + count.
//   - clearDlqRecords wipes the rows for a queue.

import request from 'supertest';
import {
  DynamoDBClient,
  ListTablesCommand,
  DeleteTableCommand,
} from '@aws-sdk/client-dynamodb';
import { DdbDlqStore } from '../../src/storage/DdbDlqStore.js';
import { DdbMessageStore } from '../../src/storage/DdbMessageStore.js';
import { QueueService } from '../../src/services/QueueService.js';
import { createApp } from '../../src/server/app.js';

const DDB_ENDPOINT = process.env.DYNAMODB_ENDPOINT || 'http://localhost:8000';
const TEST_TABLE = `mq-dlq-test-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;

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
    if (process.env.MESSAGE_QUEUE_DDB_LIVE === '1') throw err;
    return false;
  } finally {
    try {
      client.destroy();
    } catch {
      // ignore
    }
  }
}

async function buildService(): Promise<{
  svc: QueueService;
  dlqStore: DdbDlqStore;
  msgStore: DdbMessageStore;
}> {
  const msgStore = new DdbMessageStore({
    tableName: TEST_TABLE,
    endpoint: DDB_ENDPOINT,
    region: 'us-east-1',
    autoCreateTable: true,
  });
  await msgStore.init();
  const dlqStore = new DdbDlqStore({
    tableName: TEST_TABLE,
    endpoint: DDB_ENDPOINT,
    region: 'us-east-1',
  });
  await dlqStore.init();
  const svc = new QueueService({ messageStore: msgStore, dlqStore });
  await svc.hydrateFromStore();
  return { svc, dlqStore, msgStore };
}

// Gate the entire suite on MQ_DDB_INTEGRATION=1 so `npm test` works
// without a local DDB. Set MQ_DDB_INTEGRATION=1 (and ensure ddb-local
// is reachable at DYNAMODB_ENDPOINT) to actually exercise these tests.
const itDdb = process.env.MQ_DDB_INTEGRATION === '1' ? describe : describe.skip;

itDdb('DDB-backed DlqStore + redrive audit (MQ-Phase 3)', () => {
  let reachable = false;

  beforeAll(async () => {
    reachable = await ddbReachable();
    if (!reachable) {
      // eslint-disable-next-line no-console
      console.warn(
        `[ddb-dlq-store.test] DDB-local unreachable at ${DDB_ENDPOINT} — skipping suite.`,
      );
    }
  });

  afterAll(async () => {
    if (!reachable) return;
    const cleanup = new DynamoDBClient({
      region: 'us-east-1',
      endpoint: DDB_ENDPOINT,
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
    });
    try {
      await cleanup.send(new DeleteTableCommand({ TableName: TEST_TABLE }));
    } catch {
      // best-effort
    } finally {
      cleanup.destroy();
    }
  });

  const t = (name: string, fn: () => Promise<void> | void) => {
    test(name, async () => {
      if (!reachable) return;
      await fn();
    });
  };

  t('putDlqRecord + listDlqRecords + deleteDlqRecord round-trip', async () => {
    const { dlqStore } = await buildService();
    const deadAtMs = Date.now() - 60_000;
    await dlqStore.putDlqRecord({
      messageId: 'msg-1',
      queueName: 'dlq-round',
      sourceQueue: 'src-round',
      payload: '{"hello":"world"}',
      error: 'max-receive',
      attempts: 4,
      deadAtMs,
    });
    const rows = await dlqStore.listDlqRecords('dlq-round');
    expect(rows).toHaveLength(1);
    expect(rows[0].messageId).toBe('msg-1');
    expect(rows[0].attempts).toBe(4);
    expect(rows[0].deadAtMs).toBe(deadAtMs);

    await dlqStore.deleteDlqRecord('dlq-round', 'msg-1', deadAtMs);
    expect(await dlqStore.listDlqRecords('dlq-round')).toHaveLength(0);
    await dlqStore.shutdown();
  });

  t('listDlqRecords applies min_age_seconds filter', async () => {
    const { dlqStore } = await buildService();
    const now = Date.now();
    await dlqStore.putDlqRecord({
      messageId: 'old',
      queueName: 'dlq-age',
      sourceQueue: 'src',
      payload: '',
      error: 'e',
      attempts: 1,
      deadAtMs: now - 60_000, // 1 minute old
    });
    await dlqStore.putDlqRecord({
      messageId: 'fresh',
      queueName: 'dlq-age',
      sourceQueue: 'src',
      payload: '',
      error: 'e',
      attempts: 1,
      deadAtMs: now - 1_000, // 1 second old
    });
    const all = await dlqStore.listDlqRecords('dlq-age');
    expect(all).toHaveLength(2);
    const filtered = await dlqStore.listDlqRecords('dlq-age', {
      minAgeSeconds: 30,
    });
    expect(filtered.map((r) => r.messageId)).toEqual(['old']);
    await dlqStore.shutdown();
  });

  t('audit putAuditRecord + listAuditRecords newest-first', async () => {
    const { dlqStore } = await buildService();
    const t1 = Date.now() - 10_000;
    const t2 = Date.now();
    await dlqStore.putAuditRecord({
      auditId: 'a-1',
      sourceQueue: 'q-aud',
      targetQueue: 'q-aud-tgt',
      actor: 'alice',
      requestedMax: 100,
      redrivenCount: 10,
      minAgeSeconds: 30,
      auditAtMs: t1,
    });
    await dlqStore.putAuditRecord({
      auditId: 'a-2',
      sourceQueue: 'q-aud',
      targetQueue: 'q-aud-tgt',
      actor: 'bob',
      requestedMax: 50,
      redrivenCount: 7,
      auditAtMs: t2,
    });
    const audit = await dlqStore.listAuditRecords('q-aud');
    expect(audit).toHaveLength(2);
    expect(audit[0].auditId).toBe('a-2'); // newest-first
    expect(audit[0].actor).toBe('bob');
    expect(audit[1].auditId).toBe('a-1');
    expect(audit[1].minAgeSeconds).toBe(30);
    await dlqStore.shutdown();
  });

  t('end-to-end: max_receive_count triggers durable DLQ record', async () => {
    const { svc, dlqStore } = await buildService();
    await svc.createQueue({
      queue_name: 'dlq-target',
      configuration: {},
    });
    await svc.createQueue({
      queue_name: 'dlq-src',
      configuration: {
        visibility_timeout_seconds: 1, // short so we can re-receive fast
        redrive_policy: {
          dead_letter_target_arn: 'arn:message-queue:queue:dlq-target',
          max_receive_count: 1,
        },
      },
    });
    await svc.sendMessage({
      queue_name: 'dlq-src',
      message_body: 'will-fail',
    });

    // First receive (count=1). Don't ack.
    const r1 = await svc.receiveMessage({
      queue_name: 'dlq-src',
      max_number_of_messages: 1,
    });
    expect(r1.messages).toHaveLength(1);

    // Wait past visibility timeout and re-receive — count=2 > max=1 → DLQ.
    await new Promise((r) => setTimeout(r, 1500));
    await svc.receiveMessage({
      queue_name: 'dlq-src',
      max_number_of_messages: 1,
    });

    // The DLQ record should now exist.
    const rows = await dlqStore.listDlqRecords('dlq-target');
    expect(rows.length).toBeGreaterThanOrEqual(1);
    expect(rows[0].sourceQueue).toBe('dlq-src');

    await svc.deleteQueue({ queue_name: 'dlq-src' });
    await svc.deleteQueue({ queue_name: 'dlq-target' });
    await svc.shutdownAll();
    await dlqStore.shutdown();
  });

  t('redrive HTTP endpoint applies min_age_seconds + writes audit', async () => {
    const { svc, dlqStore } = await buildService();
    const app = createApp(svc, { insecure: true });
    await svc.createQueue({ queue_name: 'redrive-src', configuration: {} });
    await svc.createQueue({ queue_name: 'redrive-tgt', configuration: {} });

    // Two messages in src. Both fresh (sent_timestamp = now).
    await svc.sendMessage({
      queue_name: 'redrive-src',
      message_body: 'fresh-a',
    });
    await svc.sendMessage({
      queue_name: 'redrive-src',
      message_body: 'fresh-b',
    });

    // With min_age_seconds=300, NO messages should be redriven (both
    // are <300s old).
    const respFiltered = await request(app)
      .post('/api/v1/queues/redrive-src/redrive')
      .send({
        target_queue_name: 'redrive-tgt',
        min_age_seconds: 300,
        actor: 'tester',
      })
      .expect(200);
    expect(respFiltered.body.messages_redriven).toBe(0);
    expect(respFiltered.body.audit_id).toBeDefined();

    // Audit row exists.
    const audit = await dlqStore.listAuditRecords('redrive-src');
    expect(audit.length).toBeGreaterThanOrEqual(1);
    expect(audit[0].actor).toBe('tester');
    expect(audit[0].minAgeSeconds).toBe(300);
    expect(audit[0].redrivenCount).toBe(0);

    // With NO filter, both messages should redrive.
    const respAll = await request(app)
      .post('/api/v1/queues/redrive-src/redrive')
      .send({
        target_queue_name: 'redrive-tgt',
        actor: 'tester',
      })
      .expect(200);
    expect(respAll.body.messages_redriven).toBe(2);

    await svc.deleteQueue({ queue_name: 'redrive-src' });
    await svc.deleteQueue({ queue_name: 'redrive-tgt' });
    await svc.shutdownAll();
    await dlqStore.shutdown();
  });

  t('GET /queues/:name/dlq returns DLQ records via HTTP', async () => {
    const { svc, dlqStore } = await buildService();
    const app = createApp(svc, { insecure: true });
    await dlqStore.putDlqRecord({
      messageId: 'http-msg-1',
      queueName: 'dlq-http',
      sourceQueue: 'src-http',
      payload: '{"x":1}',
      error: 'bad',
      attempts: 3,
      deadAtMs: Date.now() - 60_000,
    });
    const resp = await request(app)
      .get('/api/v1/queues/dlq-http/dlq')
      .expect(200);
    expect(resp.body.records).toHaveLength(1);
    expect(resp.body.records[0].messageId).toBe('http-msg-1');
    await svc.shutdownAll();
    await dlqStore.shutdown();
  });

  t('GET /queues/:name/redrive/audit returns audit entries via HTTP', async () => {
    const { svc, dlqStore } = await buildService();
    const app = createApp(svc, { insecure: true });
    await dlqStore.putAuditRecord({
      auditId: 'a-http',
      sourceQueue: 'src-aud-http',
      targetQueue: 'tgt-aud-http',
      actor: 'http-tester',
      requestedMax: 10,
      redrivenCount: 3,
      auditAtMs: Date.now(),
    });
    const resp = await request(app)
      .get('/api/v1/queues/src-aud-http/redrive/audit')
      .expect(200);
    expect(resp.body.records).toHaveLength(1);
    expect(resp.body.records[0].auditId).toBe('a-http');
    await svc.shutdownAll();
    await dlqStore.shutdown();
  });

  t('clearDlqRecords removes all DLQ rows for the queue', async () => {
    const { dlqStore } = await buildService();
    await dlqStore.putDlqRecord({
      messageId: 'clr-1',
      queueName: 'dlq-clr',
      sourceQueue: 's',
      payload: '',
      error: 'e',
      attempts: 1,
      deadAtMs: Date.now(),
    });
    await dlqStore.putDlqRecord({
      messageId: 'clr-2',
      queueName: 'dlq-clr',
      sourceQueue: 's',
      payload: '',
      error: 'e',
      attempts: 1,
      deadAtMs: Date.now(),
    });
    expect(await dlqStore.listDlqRecords('dlq-clr')).toHaveLength(2);
    await dlqStore.clearDlqRecords('dlq-clr');
    expect(await dlqStore.listDlqRecords('dlq-clr')).toHaveLength(0);
    await dlqStore.shutdown();
  });
});

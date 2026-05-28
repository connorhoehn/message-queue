// test/integration/ddb-queue-metadata-store.test.ts
//
// MQ-Phase 6: DdbQueueMetadataStore round-trip against ddb-local.
//
// Same skip-when-unreachable pattern as the other ddb-*-store tests.
// Set `MESSAGE_QUEUE_DDB_LIVE=1` to hard-fail on probe miss.

import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
  ListTablesCommand,
  ResourceInUseException,
} from '@aws-sdk/client-dynamodb';
import { DdbQueueMetadataStore } from '../../src/storage/DdbQueueMetadataStore.js';
import type { QueueConfiguration } from '../../src/types/index.js';

const DDB_ENDPOINT = process.env.DYNAMODB_ENDPOINT || 'http://localhost:8000';
const TEST_TABLE = `mq-qmeta-test-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;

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

const cfg = (queue_name: string, overrides: Partial<QueueConfiguration> = {}): QueueConfiguration => ({
  queue_name,
  visibility_timeout_seconds: 30,
  message_retention_period_seconds: 345600,
  max_message_size_bytes: 262144,
  receive_wait_time_seconds: 0,
  delay_seconds: 0,
  fifo_queue: false,
  content_based_deduplication: false,
  ...overrides,
});

// Gate the entire suite on MQ_DDB_INTEGRATION=1 so `npm test` works
// without a local DDB. Set MQ_DDB_INTEGRATION=1 (and ensure ddb-local
// is reachable at DYNAMODB_ENDPOINT) to actually exercise these tests.
const itDdb = process.env.MQ_DDB_INTEGRATION === '1' ? describe : describe.skip;

itDdb('DdbQueueMetadataStore', () => {
  let store: DdbQueueMetadataStore;
  let rawClient: DynamoDBClient | null = null;
  let reachable = false;

  beforeAll(async () => {
    reachable = await ddbReachable();
    if (!reachable) return;
    // Pre-create the shared table once.
    rawClient = new DynamoDBClient({
      region: 'us-east-1',
      endpoint: DDB_ENDPOINT,
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
    });
    try {
      await rawClient.send(
        new CreateTableCommand({
          TableName: TEST_TABLE,
          AttributeDefinitions: [
            { AttributeName: 'pk', AttributeType: 'S' },
            { AttributeName: 'sk', AttributeType: 'S' },
          ],
          KeySchema: [
            { AttributeName: 'pk', KeyType: 'HASH' },
            { AttributeName: 'sk', KeyType: 'RANGE' },
          ],
          BillingMode: 'PAY_PER_REQUEST',
        }),
      );
    } catch (err) {
      if (!(err instanceof ResourceInUseException)) {
        throw err;
      }
    }
    store = new DdbQueueMetadataStore({
      tableName: TEST_TABLE,
      endpoint: DDB_ENDPOINT,
      region: 'us-east-1',
    });
    await store.init();
  }, 30000);

  afterAll(async () => {
    if (store) await store.shutdown();
    if (rawClient) {
      try {
        await rawClient.send(new DeleteTableCommand({ TableName: TEST_TABLE }));
      } catch {
        // ignore
      }
      try {
        rawClient.destroy();
      } catch {
        // ignore
      }
    }
  }, 30000);

  test('skips when ddb-local unreachable', () => {
    if (!reachable) {
      // eslint-disable-next-line no-console
      console.warn(`Skipping DdbQueueMetadataStore tests; ${DDB_ENDPOINT} unreachable`);
    }
    expect(true).toBe(true);
  });

  test('put + get round-trip with denormalized scalars', async () => {
    if (!reachable) return;
    await store.put(cfg('q-alpha', { visibility_timeout_seconds: 45 }));
    const rec = await store.get('q-alpha');
    expect(rec).not.toBeNull();
    expect(rec!.queueName).toBe('q-alpha');
    expect(rec!.config.visibility_timeout_seconds).toBe(45);
    expect(rec!.createdAtMs).toBeGreaterThan(0);
    expect(rec!.updatedAtMs).toBeGreaterThanOrEqual(rec!.createdAtMs);
  });

  test('listQueueNames + list', async () => {
    if (!reachable) return;
    await store.put(cfg('q-beta'));
    await store.put(cfg('q-gamma'));
    const names = await store.listQueueNames();
    expect(names).toEqual(expect.arrayContaining(['q-alpha', 'q-beta', 'q-gamma']));
    const recs = await store.list();
    expect(recs.length).toBeGreaterThanOrEqual(3);
  });

  test('overwrite preserves createdAtMs', async () => {
    if (!reachable) return;
    const before = await store.get('q-alpha');
    await new Promise((r) => setTimeout(r, 10));
    await store.put(cfg('q-alpha', { visibility_timeout_seconds: 90 }));
    const after = await store.get('q-alpha');
    expect(after!.createdAtMs).toBe(before!.createdAtMs);
    expect(after!.updatedAtMs).toBeGreaterThan(before!.updatedAtMs);
    expect(after!.config.visibility_timeout_seconds).toBe(90);
  });

  test('delete removes the row', async () => {
    if (!reachable) return;
    await store.delete('q-beta');
    expect(await store.get('q-beta')).toBeNull();
  });
});

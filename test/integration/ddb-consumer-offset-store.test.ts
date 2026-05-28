// test/integration/ddb-consumer-offset-store.test.ts
//
// MQ-Phase 6: DdbConsumerOffsetStore round-trip against ddb-local.
//
// Same skip-when-unreachable pattern as the other ddb-*-store tests.

import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
  ListTablesCommand,
  ResourceInUseException,
} from '@aws-sdk/client-dynamodb';
import { DdbConsumerOffsetStore } from '../../src/storage/DdbConsumerOffsetStore.js';

const DDB_ENDPOINT = process.env.DYNAMODB_ENDPOINT || 'http://localhost:8000';
const TEST_TABLE = `mq-offset-test-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;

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

// Gate the entire suite on MQ_DDB_INTEGRATION=1 so `npm test` works
// without a local DDB. Set MQ_DDB_INTEGRATION=1 (and ensure ddb-local
// is reachable at DYNAMODB_ENDPOINT) to actually exercise these tests.
const itDdb = process.env.MQ_DDB_INTEGRATION === '1' ? describe : describe.skip;

itDdb('DdbConsumerOffsetStore', () => {
  let store: DdbConsumerOffsetStore;
  let rawClient: DynamoDBClient | null = null;
  let reachable = false;

  beforeAll(async () => {
    reachable = await ddbReachable();
    if (!reachable) return;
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
    store = new DdbConsumerOffsetStore({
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
      console.warn(`Skipping DdbConsumerOffsetStore tests; ${DDB_ENDPOINT} unreachable`);
    }
    expect(true).toBe(true);
  });

  test('commit + fetch round-trip', async () => {
    if (!reachable) return;
    await store.commit('g-alpha', '0', 100);
    const rec = await store.fetch('g-alpha', '0');
    expect(rec).not.toBeNull();
    expect(rec!.offset).toBe(100);
    expect(rec!.groupId).toBe('g-alpha');
    expect(rec!.partition).toBe('0');
    expect(rec!.committedAtMs).toBeGreaterThan(0);
  });

  test('overwriting offset wins last', async () => {
    if (!reachable) return;
    await store.commit('g-alpha', '0', 200);
    await store.commit('g-alpha', '0', 300);
    const rec = await store.fetch('g-alpha', '0');
    expect(rec!.offset).toBe(300);
  });

  test('listPartitionsForGroup', async () => {
    if (!reachable) return;
    await store.commit('g-alpha', '0', 1);
    await store.commit('g-alpha', '1', 2);
    await store.commit('g-alpha', '2', 3);
    const partitions = await store.listPartitionsForGroup('g-alpha');
    expect(partitions.sort()).toEqual(['0', '1', '2']);
  });

  test('clearGroup wipes all partitions for the group', async () => {
    if (!reachable) return;
    await store.commit('g-beta', '0', 1);
    await store.commit('g-beta', '1', 2);
    await store.clearGroup('g-beta');
    expect(await store.listPartitionsForGroup('g-beta')).toEqual([]);
    expect(await store.fetch('g-beta', '0')).toBeNull();
  });
});

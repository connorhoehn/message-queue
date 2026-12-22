// Unit tests for DdbMessageStore — all DynamoDB I/O is mocked.
//
// Injection strategy: DdbMessageStore exposes `clientOverride` so we pass a
// fake DynamoDBClient. After init(), we reach in and swap the private
// `docClient` field for a controlled mock so all docClient.send() calls
// are captured. The rawClient mock handles DescribeTable in init().

import { jest } from '@jest/globals';
import {
  DescribeTableCommand,
  DynamoDBClient,
} from '@aws-sdk/client-dynamodb';
import {
  BatchWriteCommand,
  DeleteCommand,
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  QueryCommand,
  ScanCommand,
} from '@aws-sdk/lib-dynamodb';
import type { Envelope } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';
import { DdbMessageStore } from '../DdbMessageStore.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const TABLE = 'mq-test';

function makeEnvelope(
  id: string,
  body: unknown = { test: true },
  enqueuedAtMs = 1_700_000_000_000,
): Envelope<unknown> {
  return { id, body, attributes: {}, enqueuedAtMs, attemptCount: 0 };
}

function makeConfig(queue_name = 'my-queue'): QueueConfiguration {
  return {
    queue_name,
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 345600,
    max_message_size_bytes: 262144,
    receive_wait_time_seconds: 0,
    delay_seconds: 0,
    fifo_queue: false,
    content_based_deduplication: false,
  };
}

/**
 * Create a real DynamoDBClient (needed so DynamoDBDocumentClient.from() can
 * build its middleware stack), spy on rawClient.send to intercept DescribeTable,
 * then after init() replace the private docClient with a plain mock that
 * captures all document-layer calls.
 */
async function makeStore() {
  // Real client — needed so DynamoDBDocumentClient.from() works.
  // We spy on its send() so DescribeTable in init() is intercepted.
  const rawClient = new DynamoDBClient({ region: 'us-east-1' });
  const rawSend = jest.spyOn(rawClient, 'send' as any).mockResolvedValue({
    Table: { TableStatus: 'ACTIVE' },
  });

  const docSend = jest.fn<(cmd: unknown) => Promise<unknown>>().mockResolvedValue({});

  const store = new DdbMessageStore({
    tableName: TABLE,
    clientOverride: rawClient,
    autoCreateTable: false,
  });

  await store.init();

  // Inject the document-client mock so all subsequent calls go to docSend.
  (store as any).docClient = { send: docSend };

  // Clear init-time spy calls.
  rawSend.mockClear();

  return { store, rawSend, docSend };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('DdbMessageStore', () => {
  // ---- init / setup --------------------------------------------------------

  describe('init', () => {
    it('calls DescribeTable with the configured table name (autoCreate=false)', async () => {
      const rawClient = new DynamoDBClient({ region: 'us-east-1' });
      const rawSend = jest.spyOn(rawClient, 'send' as any).mockResolvedValue({
        Table: { TableStatus: 'ACTIVE' },
      });
      const store = new DdbMessageStore({
        tableName: 'my-table',
        clientOverride: rawClient,
        autoCreateTable: false,
      });
      await store.init();

      expect(rawSend).toHaveBeenCalledTimes(1);
      const cmd = rawSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(DescribeTableCommand);
      expect((cmd as any).input.TableName).toBe('my-table');
    });

    it('propagates errors from DescribeTable when table is missing', async () => {
      const rawClient = new DynamoDBClient({ region: 'us-east-1' });
      jest.spyOn(rawClient, 'send' as any).mockRejectedValue(
        new Error('ResourceNotFoundException'),
      );
      const store = new DdbMessageStore({
        tableName: 'missing',
        clientOverride: rawClient,
        autoCreateTable: false,
      });
      await expect(store.init()).rejects.toThrow('ResourceNotFoundException');
    });
  });

  // ---- putQueueConfig -------------------------------------------------------

  describe('putQueueConfig', () => {
    it('sends a PutCommand with pk=queue#<name> and sk=config', async () => {
      const { store, docSend } = await makeStore();
      const config = makeConfig('alpha');

      await store.putQueueConfig(config);

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(PutCommand);
      const input = (cmd as any).input;
      expect(input.TableName).toBe(TABLE);
      expect(input.Item.pk).toBe('queue#alpha');
      expect(input.Item.sk).toBe('config');
      expect(input.Item.config).toMatchObject({ queue_name: 'alpha' });
      expect(typeof input.Item.updatedAt).toBe('number');
    });

    it('propagates DDB errors', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(new Error('ProvisionedThroughputExceededException'));
      await expect(store.putQueueConfig(makeConfig('alpha'))).rejects.toThrow(
        'ProvisionedThroughputExceededException',
      );
    });
  });

  // ---- getQueueConfig -------------------------------------------------------

  describe('getQueueConfig', () => {
    it('sends GetCommand and deserialises the config field', async () => {
      const { store, docSend } = await makeStore();
      const config = makeConfig('beta');
      docSend.mockResolvedValueOnce({ Item: { pk: 'queue#beta', sk: 'config', config } });

      const result = await store.getQueueConfig('beta');

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(GetCommand);
      expect((cmd as any).input.TableName).toBe(TABLE);
      expect((cmd as any).input.Key).toEqual({ pk: 'queue#beta', sk: 'config' });
      expect(result).toMatchObject({ queue_name: 'beta' });
    });

    it('returns null when Item is absent', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Item: undefined });

      const result = await store.getQueueConfig('ghost');
      expect(result).toBeNull();
    });
  });

  // ---- listQueueNames -------------------------------------------------------

  describe('listQueueNames', () => {
    it('returns queue names from a single-page Scan result', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [
          { pk: 'queue#alpha' },
          { pk: 'queue#beta' },
          { pk: 'not-a-queue' },
        ],
        LastEvaluatedKey: undefined,
      });

      const names = await store.listQueueNames();

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(ScanCommand);
      expect((cmd as any).input.TableName).toBe(TABLE);
      expect((cmd as any).input.FilterExpression).toContain('sk');
      expect(names.sort()).toEqual(['alpha', 'beta']);
    });

    it('paginates when LastEvaluatedKey is set', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({
          Items: [{ pk: 'queue#page1' }],
          LastEvaluatedKey: { pk: 'queue#page1', sk: 'config' },
        })
        .mockResolvedValueOnce({
          Items: [{ pk: 'queue#page2' }],
          LastEvaluatedKey: undefined,
        });

      const names = await store.listQueueNames();
      expect(docSend).toHaveBeenCalledTimes(2);
      expect(names.sort()).toEqual(['page1', 'page2']);
    });
  });

  // ---- deleteQueue ----------------------------------------------------------

  describe('deleteQueue', () => {
    it('queries by pk then batch-deletes all items', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({
          Items: [
            { pk: 'queue#alpha', sk: 'config' },
            { pk: 'queue#alpha', sk: 'msg#0000001700000000#env-1' },
          ],
          LastEvaluatedKey: undefined,
        })
        .mockResolvedValueOnce({});

      await store.deleteQueue('alpha');

      expect(docSend).toHaveBeenCalledTimes(2);
      const batchCmd = docSend.mock.calls[1][0];
      expect(batchCmd).toBeInstanceOf(BatchWriteCommand);
      const requests = (batchCmd as any).input.RequestItems[TABLE];
      expect(requests).toHaveLength(2);
      expect(requests[0].DeleteRequest.Key).toEqual({ pk: 'queue#alpha', sk: 'config' });
    });

    it('chunks into groups of 25 when more than 25 items exist', async () => {
      const { store, docSend } = await makeStore();
      const items = Array.from({ length: 30 }, (_, i) => ({
        pk: 'queue#big',
        sk: `msg#0000001700000000#env-${i}`,
      }));
      docSend
        .mockResolvedValueOnce({ Items: items, LastEvaluatedKey: undefined })
        .mockResolvedValue({});

      await store.deleteQueue('big');

      // 1 Query + 2 BatchWrite (25 + 5)
      const batchCalls = docSend.mock.calls.slice(1);
      expect(batchCalls).toHaveLength(2);
      expect((batchCalls[0][0] as any).input.RequestItems[TABLE]).toHaveLength(25);
      expect((batchCalls[1][0] as any).input.RequestItems[TABLE]).toHaveLength(5);
    });

    it('paginates Query before batching', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({
          Items: [{ pk: 'queue#q', sk: 'config' }],
          LastEvaluatedKey: { pk: 'queue#q', sk: 'config' },
        })
        .mockResolvedValueOnce({})
        .mockResolvedValueOnce({
          Items: [{ pk: 'queue#q', sk: 'msg#0000001700000000#e1' }],
          LastEvaluatedKey: undefined,
        })
        .mockResolvedValueOnce({});

      await store.deleteQueue('q');
      expect(docSend).toHaveBeenCalledTimes(4); // 2 queries + 2 batch writes
    });
  });

  // ---- putMessage -----------------------------------------------------------

  describe('putMessage', () => {
    it('sends PutCommand with correct pk/sk/id/envelope fields', async () => {
      const { store, docSend } = await makeStore();
      const env = makeEnvelope('env-abc', { data: 'hello' }, 1_700_000_000_000);

      await store.putMessage('my-queue', env);

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(PutCommand);
      const item = (cmd as any).input.Item;
      expect(item.pk).toBe('queue#my-queue');
      expect(item.sk).toMatch(/^msg#\d{16}#env-abc$/);
      expect(item.id).toBe('env-abc');
      expect(item.enqueuedAtMs).toBe(1_700_000_000_000);
      expect(typeof item.ttl).toBe('number');
      const parsed = JSON.parse(item.envelope);
      expect(parsed.id).toBe('env-abc');
    });

    it('falls back to Date.now() for enqueuedAtMs when undefined', async () => {
      const { store, docSend } = await makeStore();
      const before = Date.now();
      const env: Envelope<unknown> = {
        id: 'env-no-ts',
        body: {},
        attributes: {},
        enqueuedAtMs: undefined as unknown as number,
        attemptCount: 0,
      };
      await store.putMessage('q', env);
      const after = Date.now();
      const item = (docSend.mock.calls[0][0] as any).input.Item;
      expect(item.enqueuedAtMs).toBeGreaterThanOrEqual(before);
      expect(item.enqueuedAtMs).toBeLessThanOrEqual(after);
    });
  });

  // ---- putMessageBatch ------------------------------------------------------

  describe('putMessageBatch', () => {
    it('no-ops for empty array', async () => {
      const { store, docSend } = await makeStore();
      await store.putMessageBatch('q', []);
      expect(docSend).not.toHaveBeenCalled();
    });

    it('sends a single BatchWriteCommand for ≤25 envelopes', async () => {
      const { store, docSend } = await makeStore();
      const envelopes = Array.from({ length: 10 }, (_, i) => makeEnvelope(`env-${i}`));

      await store.putMessageBatch('my-queue', envelopes);

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(BatchWriteCommand);
      const requests = (cmd as any).input.RequestItems[TABLE];
      expect(requests).toHaveLength(10);
      requests.forEach((r: any) => {
        expect(r.PutRequest.Item.pk).toBe('queue#my-queue');
      });
    });

    it('chunks at 25 items per BatchWrite call', async () => {
      const { store, docSend } = await makeStore();
      const envelopes = Array.from({ length: 60 }, (_, i) => makeEnvelope(`env-${i}`));

      await store.putMessageBatch('q', envelopes);

      // 3 calls: 25 + 25 + 10
      expect(docSend).toHaveBeenCalledTimes(3);
      expect((docSend.mock.calls[0][0] as any).input.RequestItems[TABLE]).toHaveLength(25);
      expect((docSend.mock.calls[1][0] as any).input.RequestItems[TABLE]).toHaveLength(25);
      expect((docSend.mock.calls[2][0] as any).input.RequestItems[TABLE]).toHaveLength(10);
    });
  });

  describe('unprocessed batch writes', () => {
    it('resends what DynamoDB did not process', async () => {
      const { store, docSend } = await makeStore();
      const refused = { PutRequest: { Item: { pk: 'queue#q', sk: 'msg#e2' } } };
      docSend
        .mockResolvedValueOnce({ UnprocessedItems: { [TABLE]: [refused] } })
        .mockResolvedValue({});
      await store.putMessageBatch('q', [makeEnvelope('e1'), makeEnvelope('e2')]);
      expect(docSend).toHaveBeenCalledTimes(2);
      expect((docSend.mock.calls[1][0] as any).input.RequestItems[TABLE]).toEqual([refused]);
    });

    it('rejects when a write stays unprocessed', async () => {
      const { store, docSend } = await makeStore();
      const refused = { PutRequest: { Item: { pk: 'queue#q', sk: 'msg#e1' } } };
      docSend.mockResolvedValue({ UnprocessedItems: { [TABLE]: [refused] } });
      await expect(store.putMessageBatch('q', [makeEnvelope('e1')])).rejects.toThrow('unprocessed');
    });
  });

  // ---- deleteMessage --------------------------------------------------------

  describe('deleteMessage', () => {
    it('queries by prefix+id then issues DeleteCommand per match', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({
          Items: [{ pk: 'queue#q', sk: 'msg#0000001700000000#env-xyz' }],
        })
        .mockResolvedValueOnce({});

      await store.deleteMessage('q', 'env-xyz');

      expect(docSend).toHaveBeenCalledTimes(2);
      const queryCmd = docSend.mock.calls[0][0];
      expect(queryCmd).toBeInstanceOf(QueryCommand);
      expect((queryCmd as any).input.ExpressionAttributeValues[':id']).toBe('env-xyz');
      expect((queryCmd as any).input.ExpressionAttributeValues[':prefix']).toBe('msg#');

      const delCmd = docSend.mock.calls[1][0];
      expect(delCmd).toBeInstanceOf(DeleteCommand);
      expect((delCmd as any).input.Key).toEqual({
        pk: 'queue#q',
        sk: 'msg#0000001700000000#env-xyz',
      });
    });

    it('does nothing when the query returns no items', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [] });

      await store.deleteMessage('q', 'ghost-id');
      expect(docSend).toHaveBeenCalledTimes(1);
      expect(docSend.mock.calls[0][0]).toBeInstanceOf(QueryCommand);
    });
  });

  // ---- loadPending ----------------------------------------------------------

  describe('loadPending', () => {
    it('queries for msg# prefix and deserialises envelopes', async () => {
      const { store, docSend } = await makeStore();
      const env = makeEnvelope('env-load', { hello: 'world' });
      docSend.mockResolvedValueOnce({
        Items: [
          {
            pk: 'queue#q',
            sk: 'msg#0000001700000000#env-load',
            id: 'env-load',
            enqueuedAtMs: 1_700_000_000_000,
            envelope: JSON.stringify(env),
            ttl: 9999999,
          },
        ],
        LastEvaluatedKey: undefined,
      });

      const results = await store.loadPending('q');

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(QueryCommand);
      expect((cmd as any).input.ExpressionAttributeValues[':prefix']).toBe('msg#');
      expect(results).toHaveLength(1);
      expect(results[0].id).toBe('env-load');
    });

    it('paginates until LastEvaluatedKey is undefined', async () => {
      const { store, docSend } = await makeStore();
      const env1 = makeEnvelope('e1');
      const env2 = makeEnvelope('e2');
      docSend
        .mockResolvedValueOnce({
          Items: [{ envelope: JSON.stringify(env1) }],
          LastEvaluatedKey: { pk: 'queue#q', sk: 'msg#0000001700000000#e1' },
        })
        .mockResolvedValueOnce({
          Items: [{ envelope: JSON.stringify(env2) }],
          LastEvaluatedKey: undefined,
        });

      const results = await store.loadPending('q');
      expect(docSend).toHaveBeenCalledTimes(2);
      expect(results.map((e) => e.id)).toEqual(['e1', 'e2']);
    });
  });

  // ---- approximateMessageCount ---------------------------------------------

  describe('approximateMessageCount', () => {
    it('returns the Count field from a Count-mode Query', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Count: 42, LastEvaluatedKey: undefined });

      const count = await store.approximateMessageCount('my-queue');

      expect(count).toBe(42);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(QueryCommand);
      expect((cmd as any).input.Select).toBe('COUNT');
    });

    it('accumulates Count across pages', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({ Count: 10, LastEvaluatedKey: { pk: 'x', sk: 'y' } })
        .mockResolvedValueOnce({ Count: 7, LastEvaluatedKey: undefined });

      const count = await store.approximateMessageCount('q');
      expect(count).toBe(17);
    });

    it('returns 0 when Count is absent in the response', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ LastEvaluatedKey: undefined });

      const count = await store.approximateMessageCount('q');
      expect(count).toBe(0);
    });
  });

  // ---- SK time-ordering / key shape ----------------------------------------

  describe('SK time-ordering', () => {
    it('zero-pads enqueuedAtMs to 16 digits', async () => {
      const { store, docSend } = await makeStore();
      const env = makeEnvelope('env-ts', {}, 1234);
      await store.putMessage('q', env);

      const item = (docSend.mock.calls[0][0] as any).input.Item;
      const sk: string = item.sk;
      const parts = sk.split('#');
      expect(parts[1]).toHaveLength(16);
      expect(parts[1]).toBe('0000000000001234');
    });

    it('PK is queue#<queueName>', async () => {
      const { store, docSend } = await makeStore();
      await store.putMessage('special-queue', makeEnvelope('e1'));
      const item = (docSend.mock.calls[0][0] as any).input.Item;
      expect(item.pk).toBe('queue#special-queue');
    });
  });

  // ---- shutdown ------------------------------------------------------------

  describe('shutdown', () => {
    it('resolves without throwing', async () => {
      const { store } = await makeStore();
      await expect(store.shutdown()).resolves.toBeUndefined();
    });
  });
});

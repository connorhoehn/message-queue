// Unit tests for DdbConsumerOffsetStore.
//
// Mock strategy: real DynamoDBClient (so DynamoDBDocumentClient.from() builds
// its middleware stack), then after init() replace the private docClient with
// a plain { send: jest.fn() } mock — same pattern as DdbMessageStore.test.ts.

import { jest } from '@jest/globals';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  BatchWriteCommand,
  GetCommand,
  PutCommand,
  QueryCommand,
} from '@aws-sdk/lib-dynamodb';
import { DdbConsumerOffsetStore } from '../DdbConsumerOffsetStore.js';

const TABLE = 'mq-test';

async function makeStore() {
  const rawClient = new DynamoDBClient({ region: 'us-east-1' });
  const docSend = jest.fn<(cmd: unknown) => Promise<unknown>>().mockResolvedValue({});
  const store = new DdbConsumerOffsetStore({ tableName: TABLE, clientOverride: rawClient });
  await store.init();
  (store as any).docClient = { send: docSend };
  return { store, docSend };
}

// ---------------------------------------------------------------------------

describe('DdbConsumerOffsetStore', () => {
  // ---- commit --------------------------------------------------------------

  describe('commit', () => {
    it('sends PutCommand with correct pk/sk and offset', async () => {
      const { store, docSend } = await makeStore();
      await store.commit('group-1', 'p0', 42);

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof PutCommand>;
      expect(cmd).toBeInstanceOf(PutCommand);
      expect(cmd.input.TableName).toBe(TABLE);
      expect(cmd.input.Item).toMatchObject({
        pk: 'offset#group-1',
        sk: 'partition#p0',
        group_id: 'group-1',
        partition: 'p0',
        committed_offset: 42,
      });
      expect(typeof cmd.input.Item!.last_commit_ms).toBe('number');
    });

    it('uses offset#<groupId> PK prefix', async () => {
      const { store, docSend } = await makeStore();
      await store.commit('my-group', 'shard-3', 7);
      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof PutCommand>;
      expect(cmd.input.Item!.pk).toBe('offset#my-group');
      expect(cmd.input.Item!.sk).toBe('partition#shard-3');
    });
  });

  // ---- fetch ---------------------------------------------------------------

  describe('fetch', () => {
    it('returns null when Item is absent', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Item: undefined });
      const result = await store.fetch('g1', 'p0');
      expect(result).toBeNull();
    });

    it('sends GetCommand with the correct key', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Item: undefined });
      await store.fetch('my-group', 'partition-2');
      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof GetCommand>;
      expect(cmd).toBeInstanceOf(GetCommand);
      expect(cmd.input.Key).toEqual({
        pk: 'offset#my-group',
        sk: 'partition#partition-2',
      });
    });

    it('returns ConsumerOffsetRecord when Item is present', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Item: {
          group_id: 'g1',
          partition: 'p0',
          committed_offset: 55,
          last_commit_ms: 9999,
        },
      });
      const result = await store.fetch('g1', 'p0');
      expect(result).toMatchObject({
        groupId: 'g1',
        partition: 'p0',
        offset: 55,
        committedAtMs: 9999,
      });
    });
  });

  // ---- listPartitionsForGroup ----------------------------------------------

  describe('listPartitionsForGroup', () => {
    it('queries with pk = offset#<groupId>', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });
      await store.listPartitionsForGroup('grp-A');
      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof QueryCommand>;
      expect(cmd).toBeInstanceOf(QueryCommand);
      expect(cmd.input.ExpressionAttributeValues![':pk']).toBe('offset#grp-A');
    });

    it('returns empty array when no partitions', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });
      const result = await store.listPartitionsForGroup('empty-group');
      expect(result).toEqual([]);
    });

    it('collects partition strings from items', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [{ partition: 'p0' }, { partition: 'p1' }, { partition: 'p2' }],
        LastEvaluatedKey: undefined,
      });
      const result = await store.listPartitionsForGroup('g');
      expect(result).toEqual(['p0', 'p1', 'p2']);
    });

    it('paginates across multiple pages', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({ Items: [{ partition: 'p0' }], LastEvaluatedKey: { pk: 'cursor' } })
        .mockResolvedValueOnce({ Items: [{ partition: 'p1' }], LastEvaluatedKey: undefined });
      const result = await store.listPartitionsForGroup('g');
      expect(result).toEqual(['p0', 'p1']);
      expect(docSend).toHaveBeenCalledTimes(2);
    });
  });

  // ---- clearGroup ----------------------------------------------------------

  describe('clearGroup', () => {
    it('is a no-op when no items exist', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });
      await store.clearGroup('empty-group');
      // Only one call: the Query; no BatchWrite needed.
      expect(docSend).toHaveBeenCalledTimes(1);
      expect(docSend.mock.calls[0][0]).toBeInstanceOf(QueryCommand);
    });

    it('batch-deletes items in chunks of 25', async () => {
      const { store, docSend } = await makeStore();
      // 30 items → two chunks: 25 + 5
      const items = Array.from({ length: 30 }, (_, i) => ({
        pk: `offset#g`,
        sk: `partition#p${i}`,
      }));
      docSend
        .mockResolvedValueOnce({ Items: items, LastEvaluatedKey: undefined }) // Query
        .mockResolvedValue({}); // BatchWrite calls
      await store.clearGroup('g');
      // 1 Query + 2 BatchWrite (25 + 5)
      expect(docSend).toHaveBeenCalledTimes(3);
      const batchCall1 = docSend.mock.calls[1][0] as InstanceType<typeof BatchWriteCommand>;
      expect(batchCall1).toBeInstanceOf(BatchWriteCommand);
      expect(batchCall1.input.RequestItems![TABLE]).toHaveLength(25);
      const batchCall2 = docSend.mock.calls[2][0] as InstanceType<typeof BatchWriteCommand>;
      expect(batchCall2.input.RequestItems![TABLE]).toHaveLength(5);
    });

    it('paginates the Query when items span pages', async () => {
      const { store, docSend } = await makeStore();
      const page1Items = [{ pk: 'offset#g', sk: 'partition#p0' }];
      const page2Items = [{ pk: 'offset#g', sk: 'partition#p1' }];
      docSend
        .mockResolvedValueOnce({ Items: page1Items, LastEvaluatedKey: { pk: 'cursor' } })
        .mockResolvedValueOnce({}) // BatchWrite for page1
        .mockResolvedValueOnce({ Items: page2Items, LastEvaluatedKey: undefined })
        .mockResolvedValueOnce({}); // BatchWrite for page2
      await store.clearGroup('g');
      expect(docSend).toHaveBeenCalledTimes(4);
    });
  });
});

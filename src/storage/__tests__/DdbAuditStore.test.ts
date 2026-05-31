// Unit tests for DdbAuditStore.
//
// Mock strategy: real DynamoDBClient (so DynamoDBDocumentClient.from() builds
// its middleware stack), then after init() replace the private docClient with
// a plain { send: jest.fn() } mock — same pattern as DdbConsumerOffsetStore.test.ts
// and DdbMessageStore.test.ts.

import { jest } from '@jest/globals';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  DeleteCommand,
  PutCommand,
  QueryCommand,
} from '@aws-sdk/lib-dynamodb';
import { DdbAuditStore } from '../DdbAuditStore.js';
import type { AuditEntry } from '../AuditStore.js';

const TABLE = 'mq-test';
const AUDIT_PK = 'audit#log';

async function makeStore() {
  const rawClient = new DynamoDBClient({ region: 'us-east-1' });
  const docSend = jest.fn<(cmd: unknown) => Promise<unknown>>().mockResolvedValue({});
  const store = new DdbAuditStore({ tableName: TABLE, clientOverride: rawClient });
  await store.init();
  (store as any).docClient = { send: docSend };
  return { store, docSend };
}

function makeEntry(overrides: Partial<AuditEntry> = {}): AuditEntry {
  return {
    timestamp: '2026-05-31T00:00:00.000Z',
    client_id: 'client-A',
    operation: 'quota:set',
    target_resource: 'client-id=client-A',
    ...overrides,
  };
}

// ---------------------------------------------------------------------------

describe('DdbAuditStore', () => {
  // ---- init / shutdown ----------------------------------------------------

  describe('init / shutdown', () => {
    it('uses clientOverride and does not own the connection', async () => {
      const rawClient = new DynamoDBClient({ region: 'us-east-1' });
      const destroySpy = jest.spyOn(rawClient, 'destroy');
      const store = new DdbAuditStore({ tableName: TABLE, clientOverride: rawClient });
      await store.init();
      await store.shutdown();
      expect(destroySpy).not.toHaveBeenCalled();
    });

    it('builds its own client (and destroys it on shutdown) when no override is given', async () => {
      const store = new DdbAuditStore({ tableName: TABLE, region: 'us-east-1' });
      await store.init();
      const raw = (store as any).rawClient as DynamoDBClient;
      const destroySpy = jest.spyOn(raw, 'destroy');
      await store.shutdown();
      expect(destroySpy).toHaveBeenCalledTimes(1);
    });

    it('reads tableName from MESSAGE_QUEUE_TABLE env when no opt given', async () => {
      const prev = process.env.MESSAGE_QUEUE_TABLE;
      process.env.MESSAGE_QUEUE_TABLE = 'env-table';
      try {
        const store = new DdbAuditStore({ clientOverride: new DynamoDBClient({ region: 'us-east-1' }) });
        expect((store as any).tableName).toBe('env-table');
      } finally {
        if (prev === undefined) delete process.env.MESSAGE_QUEUE_TABLE;
        else process.env.MESSAGE_QUEUE_TABLE = prev;
      }
    });

    it('falls back to "mq-messages" when neither opt nor env is set', async () => {
      const prev = process.env.MESSAGE_QUEUE_TABLE;
      delete process.env.MESSAGE_QUEUE_TABLE;
      try {
        const store = new DdbAuditStore({ clientOverride: new DynamoDBClient({ region: 'us-east-1' }) });
        expect((store as any).tableName).toBe('mq-messages');
      } finally {
        if (prev !== undefined) process.env.MESSAGE_QUEUE_TABLE = prev;
      }
    });
  });

  // ---- put -----------------------------------------------------------------

  describe('put', () => {
    it('sends a PutCommand with the correct pk + ttl derived from timestamp', async () => {
      const { store, docSend } = await makeStore();
      const entry = makeEntry({ timestamp: '2026-05-31T00:00:00.000Z' });
      await store.put(entry);

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof PutCommand>;
      expect(cmd).toBeInstanceOf(PutCommand);
      expect(cmd.input.TableName).toBe(TABLE);

      const item = cmd.input.Item!;
      expect(item.pk).toBe(AUDIT_PK);
      expect(item.timestamp).toBe('2026-05-31T00:00:00.000Z');
      expect(item.client_id).toBe('client-A');
      expect(item.operation).toBe('quota:set');
      expect(item.target_resource).toBe('client-id=client-A');

      const expectedAtMs = Date.parse('2026-05-31T00:00:00.000Z');
      const expectedTtl = Math.floor(expectedAtMs / 1000) + 365 * 24 * 60 * 60;
      expect(item.ttl).toBe(expectedTtl);
    });

    it('produces zero-padded, monotonically increasing SKs within the same ms', async () => {
      const { store, docSend } = await makeStore();
      const entry = makeEntry({ timestamp: '2026-05-31T00:00:00.000Z' });
      await store.put(entry);
      await store.put(entry);
      await store.put(entry);

      const sks = docSend.mock.calls.map(
        (call) => (call[0] as InstanceType<typeof PutCommand>).input.Item!.sk as string,
      );
      // 16-char ms component, separator, 6-char sequence
      for (const sk of sks) {
        expect(sk).toMatch(/^\d{16}#\d{6}$/);
      }
      // Strictly ascending (sequence increments)
      expect(sks[0] < sks[1]).toBe(true);
      expect(sks[1] < sks[2]).toBe(true);
    });

    it('includes old_value / new_value only when defined', async () => {
      const { store, docSend } = await makeStore();
      await store.put(makeEntry({ old_value: { quota: 100 }, new_value: { quota: 200 } }));
      await store.put(makeEntry()); // neither

      const withBoth = docSend.mock.calls[0][0] as InstanceType<typeof PutCommand>;
      expect(withBoth.input.Item).toMatchObject({
        old_value: { quota: 100 },
        new_value: { quota: 200 },
      });

      const withoutEither = docSend.mock.calls[1][0] as InstanceType<typeof PutCommand>;
      expect(withoutEither.input.Item).not.toHaveProperty('old_value');
      expect(withoutEither.input.Item).not.toHaveProperty('new_value');
    });

    it('falls back to Date.now() when the timestamp is unparseable', async () => {
      const { store, docSend } = await makeStore();
      const before = Math.floor(Date.now() / 1000);
      await store.put(makeEntry({ timestamp: 'not a date' }));
      const after = Math.floor(Date.now() / 1000);

      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof PutCommand>;
      const ttl = cmd.input.Item!.ttl as number;
      const baseTtl = 365 * 24 * 60 * 60;
      expect(ttl).toBeGreaterThanOrEqual(before + baseTtl);
      expect(ttl).toBeLessThanOrEqual(after + baseTtl);
      // SK ms component should be a fresh now-ms, not NaN
      const sk = cmd.input.Item!.sk as string;
      expect(sk).toMatch(/^\d{16}#\d{6}$/);
    });
  });

  // ---- list ---------------------------------------------------------------

  describe('list', () => {
    function entryItem(i: number) {
      return {
        timestamp: `2026-05-31T00:00:0${i}.000Z`,
        client_id: `c${i}`,
        operation: 'op',
        target_resource: `r${i}`,
        old_value: { v: i - 1 },
        new_value: { v: i },
      };
    }

    it('sends a QueryCommand with ScanIndexForward=false (newest first)', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });
      await store.list();
      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof QueryCommand>;
      expect(cmd).toBeInstanceOf(QueryCommand);
      expect(cmd.input.ExpressionAttributeValues![':pk']).toBe(AUDIT_PK);
      expect(cmd.input.ScanIndexForward).toBe(false);
    });

    it('returns parsed AuditEntry rows', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [entryItem(1), entryItem(2)],
        LastEvaluatedKey: undefined,
      });
      const result = await store.list();
      expect(result).toHaveLength(2);
      expect(result[0]).toEqual({
        timestamp: '2026-05-31T00:00:01.000Z',
        client_id: 'c1',
        operation: 'op',
        target_resource: 'r1',
        old_value: { v: 0 },
        new_value: { v: 1 },
      });
    });

    it('caps limit at 1000 and minimum at 1', async () => {
      const { store, docSend } = await makeStore();
      const bigBatch = Array.from({ length: 2000 }, (_, i) => entryItem(i));
      docSend.mockResolvedValueOnce({ Items: bigBatch, LastEvaluatedKey: undefined });
      const result = await store.list({ limit: 99999 });
      expect(result).toHaveLength(1000);

      docSend.mockReset();
      docSend.mockResolvedValueOnce({ Items: [entryItem(1)], LastEvaluatedKey: undefined });
      const oneResult = await store.list({ limit: 0 });
      expect(oneResult).toHaveLength(1);
    });

    it('honors limit (default 100)', async () => {
      const { store, docSend } = await makeStore();
      const items = Array.from({ length: 250 }, (_, i) => entryItem(i));
      docSend.mockResolvedValueOnce({ Items: items, LastEvaluatedKey: undefined });
      const result = await store.list();
      expect(result).toHaveLength(100);
    });

    it('skips the first N rows when offset is given', async () => {
      const { store, docSend } = await makeStore();
      const items = Array.from({ length: 10 }, (_, i) => entryItem(i));
      docSend.mockResolvedValueOnce({ Items: items, LastEvaluatedKey: undefined });
      const result = await store.list({ offset: 3, limit: 4 });
      expect(result).toHaveLength(4);
      expect(result.map((r) => r.client_id)).toEqual(['c3', 'c4', 'c5', 'c6']);
    });

    it('paginates across multiple Query pages', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({
          Items: [entryItem(1), entryItem(2)],
          LastEvaluatedKey: { pk: 'cursor' },
        })
        .mockResolvedValueOnce({
          Items: [entryItem(3)],
          LastEvaluatedKey: undefined,
        });
      const result = await store.list({ limit: 5 });
      expect(result).toHaveLength(3);
      expect(result.map((r) => r.client_id)).toEqual(['c1', 'c2', 'c3']);
      expect(docSend).toHaveBeenCalledTimes(2);
    });

    it('returns an empty array when nothing matches', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });
      expect(await store.list()).toEqual([]);
    });
  });

  // ---- count ---------------------------------------------------------------

  describe('count', () => {
    it('sums the Count field across pages with Select=COUNT', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({ Count: 7, LastEvaluatedKey: { pk: 'cursor' } })
        .mockResolvedValueOnce({ Count: 4, LastEvaluatedKey: undefined });
      const total = await store.count();
      expect(total).toBe(11);
      expect(docSend).toHaveBeenCalledTimes(2);
      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof QueryCommand>;
      expect(cmd.input.Select).toBe('COUNT');
    });

    it('returns 0 when partition is empty', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Count: 0, LastEvaluatedKey: undefined });
      expect(await store.count()).toBe(0);
    });
  });

  // ---- clear ---------------------------------------------------------------

  describe('clear', () => {
    it('is a no-op when partition is empty', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });
      await store.clear();
      expect(docSend).toHaveBeenCalledTimes(1);
      expect(docSend.mock.calls[0][0]).toBeInstanceOf(QueryCommand);
    });

    it('issues a DeleteCommand per row, on every page', async () => {
      const { store, docSend } = await makeStore();
      const page1 = [
        { pk: AUDIT_PK, sk: 'sk1' },
        { pk: AUDIT_PK, sk: 'sk2' },
      ];
      const page2 = [{ pk: AUDIT_PK, sk: 'sk3' }];
      docSend
        .mockResolvedValueOnce({ Items: page1, LastEvaluatedKey: { pk: 'cursor' } })
        .mockResolvedValueOnce({}) // delete sk1
        .mockResolvedValueOnce({}) // delete sk2
        .mockResolvedValueOnce({ Items: page2, LastEvaluatedKey: undefined })
        .mockResolvedValueOnce({}); // delete sk3
      await store.clear();

      // 2 Queries + 3 Deletes = 5 calls
      expect(docSend).toHaveBeenCalledTimes(5);
      const deletes = docSend.mock.calls
        .map((c) => c[0])
        .filter((c): c is InstanceType<typeof DeleteCommand> => c instanceof DeleteCommand);
      expect(deletes).toHaveLength(3);
      expect(deletes.map((d) => d.input.Key)).toEqual([
        { pk: AUDIT_PK, sk: 'sk1' },
        { pk: AUDIT_PK, sk: 'sk2' },
        { pk: AUDIT_PK, sk: 'sk3' },
      ]);
    });
  });
});

// Unit tests for DdbDlqStore — all DynamoDB I/O is mocked.
//
// Injection strategy: DdbDlqStore exposes `clientOverride` so we pass a
// real DynamoDBClient (needed so DynamoDBDocumentClient.from() can build its
// middleware stack). After init(), we reach in and swap the private
// `docClient` field for a plain mock that captures all document-layer calls.
// DdbDlqStore.init() does NOT call DescribeTable — it just calls
// DynamoDBDocumentClient.from(), so no rawClient spy is needed.

import { jest } from '@jest/globals';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  BatchWriteCommand,
  DeleteCommand,
  PutCommand,
  QueryCommand,
} from '@aws-sdk/lib-dynamodb';
import { DdbDlqStore } from '../DdbDlqStore.js';
import type { DlqRecord, RedriveAuditRecord } from '../DlqStore.js';

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const TABLE = 'mq-test';
const DLQ_TTL_SECONDS = 30 * 24 * 60 * 60;
const AUDIT_TTL_SECONDS = 365 * 24 * 60 * 60;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

async function makeStore() {
  // Real DynamoDBClient needed so DynamoDBDocumentClient.from() builds its
  // middleware stack. We spy on send() to intercept init() — this store has
  // no init() DescribeTable, it just sets up docClient.
  // After init(), replace store.docClient with a plain mock.
  const rawClient = new DynamoDBClient({ region: 'us-east-1' });
  const docSend = jest.fn<(cmd: unknown) => Promise<unknown>>().mockResolvedValue({});
  const store = new DdbDlqStore({ tableName: TABLE, clientOverride: rawClient });
  await store.init();
  (store as any).docClient = { send: docSend };
  return { store, docSend };
}

function makeDlqRecord(overrides: Partial<DlqRecord> = {}): DlqRecord {
  return {
    messageId: 'msg-abc-123',
    queueName: 'my-dlq',
    sourceQueue: 'my-source',
    payload: '{"body":"hello"}',
    error: 'max attempts exceeded',
    attempts: 5,
    deadAtMs: 1_700_000_000_000,
    ...overrides,
  };
}

function makeAuditRecord(overrides: Partial<RedriveAuditRecord> = {}): RedriveAuditRecord {
  return {
    auditId: 'audit-uuid-1',
    sourceQueue: 'my-dlq',
    targetQueue: 'my-source',
    actor: 'user@example.com',
    requestedMax: 10,
    redrivenCount: 7,
    auditAtMs: 1_700_000_000_000,
    ...overrides,
  };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('DdbDlqStore', () => {
  // ---- init -----------------------------------------------------------------

  describe('init', () => {
    it('resolves without error using clientOverride', async () => {
      const rawClient = new DynamoDBClient({ region: 'us-east-1' });
      const store = new DdbDlqStore({ tableName: TABLE, clientOverride: rawClient });
      await expect(store.init()).resolves.toBeUndefined();
    });

    it('does not call DescribeTable during init', async () => {
      const rawClient = new DynamoDBClient({ region: 'us-east-1' });
      const rawSend = jest.spyOn(rawClient, 'send' as any).mockResolvedValue({});
      const store = new DdbDlqStore({ tableName: TABLE, clientOverride: rawClient });
      await store.init();
      expect(rawSend).not.toHaveBeenCalled();
    });
  });

  // ---- putDlqRecord ---------------------------------------------------------

  describe('putDlqRecord', () => {
    it('sends a PutCommand with pk=dlq#<queueName>', async () => {
      const { store, docSend } = await makeStore();
      const record = makeDlqRecord();

      await store.putDlqRecord(record);

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(PutCommand);
      const item = (cmd as any).input.Item;
      expect(item.pk).toBe('dlq#my-dlq');
    });

    it('sk contains 16-digit zero-padded deadAtMs and messageId', async () => {
      const { store, docSend } = await makeStore();
      const record = makeDlqRecord({ deadAtMs: 1_700_000_000_000, messageId: 'msg-xyz' });

      await store.putDlqRecord(record);

      const item = (docSend.mock.calls[0][0] as any).input.Item;
      expect(item.sk).toBe('dlq#0001700000000000#msg-xyz');
    });

    it('zero-pads small deadAtMs values to 16 digits in sk', async () => {
      const { store, docSend } = await makeStore();
      const record = makeDlqRecord({ deadAtMs: 12345, messageId: 'msg-small' });

      await store.putDlqRecord(record);

      const item = (docSend.mock.calls[0][0] as any).input.Item;
      const sk: string = item.sk;
      // sk = "dlq#<16-padded>#<messageId>"
      const parts = sk.split('#');
      expect(parts[1]).toBe('0000000000012345');
      expect(parts[1]).toHaveLength(16);
      expect(parts[2]).toBe('msg-small');
    });

    it('sets TTL = floor(deadAtMs/1000) + 30 days in seconds', async () => {
      const { store, docSend } = await makeStore();
      const deadAtMs = 1_700_000_000_000;
      const record = makeDlqRecord({ deadAtMs });

      await store.putDlqRecord(record);

      const item = (docSend.mock.calls[0][0] as any).input.Item;
      const expectedTtl = Math.floor(deadAtMs / 1000) + DLQ_TTL_SECONDS;
      expect(item.ttl).toBe(expectedTtl);
    });

    it('writes all record fields into the DDB item', async () => {
      const { store, docSend } = await makeStore();
      const record = makeDlqRecord();

      await store.putDlqRecord(record);

      const cmd = docSend.mock.calls[0][0] as any;
      const item = cmd.input.Item;
      expect(item.messageId).toBe(record.messageId);
      expect(item.queueName).toBe(record.queueName);
      expect(item.sourceQueue).toBe(record.sourceQueue);
      expect(item.payload).toBe(record.payload);
      expect(item.error).toBe(record.error);
      expect(item.attempts).toBe(record.attempts);
      expect(item.deadAtMs).toBe(record.deadAtMs);
      expect(cmd.input.TableName).toBe(TABLE);
    });

    it('propagates DDB errors', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(new Error('ProvisionedThroughputExceededException'));
      await expect(store.putDlqRecord(makeDlqRecord())).rejects.toThrow(
        'ProvisionedThroughputExceededException',
      );
    });
  });

  // ---- listDlqRecords -------------------------------------------------------

  describe('listDlqRecords', () => {
    it('sends QueryCommand with pk=dlq#<queueName> and ScanIndexForward=false', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });

      await store.listDlqRecords('my-dlq');

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(QueryCommand);
      const input = (cmd as any).input;
      expect(input.TableName).toBe(TABLE);
      expect(input.ExpressionAttributeValues[':pk']).toBe('dlq#my-dlq');
      expect(input.ScanIndexForward).toBe(false);
    });

    it('returns empty array when no items exist', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });

      const result = await store.listDlqRecords('empty-dlq');
      expect(result).toEqual([]);
    });

    it('maps DDB items to DlqRecord shape', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [
          {
            messageId: 'msg-1',
            queueName: 'my-dlq',
            sourceQueue: 'origin',
            payload: '{}',
            error: 'boom',
            attempts: 3,
            deadAtMs: 1_700_000_000_000,
          },
        ],
        LastEvaluatedKey: undefined,
      });

      const result = await store.listDlqRecords('my-dlq');
      expect(result).toHaveLength(1);
      expect(result[0]).toMatchObject({
        messageId: 'msg-1',
        queueName: 'my-dlq',
        sourceQueue: 'origin',
        payload: '{}',
        error: 'boom',
        attempts: 3,
        deadAtMs: 1_700_000_000_000,
      });
    });

    it('paginates across multiple pages and collects all records', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({
          Items: [{ messageId: 'm1', queueName: 'q', sourceQueue: 's', payload: '', error: '', attempts: 1, deadAtMs: 100 }],
          LastEvaluatedKey: { pk: 'dlq#q', sk: 'dlq#0000000000000100#m1' },
        })
        .mockResolvedValueOnce({
          Items: [{ messageId: 'm2', queueName: 'q', sourceQueue: 's', payload: '', error: '', attempts: 2, deadAtMs: 200 }],
          LastEvaluatedKey: undefined,
        });

      const result = await store.listDlqRecords('q');
      expect(docSend).toHaveBeenCalledTimes(2);
      expect(result.map((r) => r.messageId)).toEqual(['m1', 'm2']);
    });

    it('respects opts.limit and stops collecting after limit is reached', async () => {
      const { store, docSend } = await makeStore();
      const items = Array.from({ length: 10 }, (_, i) => ({
        messageId: `msg-${i}`,
        queueName: 'q',
        sourceQueue: 's',
        payload: '',
        error: '',
        attempts: 1,
        deadAtMs: 1_000_000 + i,
      }));
      docSend.mockResolvedValueOnce({ Items: items, LastEvaluatedKey: undefined });

      const result = await store.listDlqRecords('q', { limit: 3 });
      expect(result).toHaveLength(3);
    });

    it('minAgeSeconds filters out records that are too recent', async () => {
      const { store, docSend } = await makeStore();
      const now = Date.now();
      // deadAtMs 5 seconds ago — should be filtered by minAgeSeconds=60
      const recentDeadAtMs = now - 5_000;
      // deadAtMs 120 seconds ago — should pass minAgeSeconds=60
      const oldDeadAtMs = now - 120_000;

      docSend.mockResolvedValueOnce({
        Items: [
          { messageId: 'recent', queueName: 'q', sourceQueue: 's', payload: '', error: '', attempts: 1, deadAtMs: recentDeadAtMs },
          { messageId: 'old', queueName: 'q', sourceQueue: 's', payload: '', error: '', attempts: 1, deadAtMs: oldDeadAtMs },
        ],
        LastEvaluatedKey: undefined,
      });

      const result = await store.listDlqRecords('q', { minAgeSeconds: 60 });
      expect(result.map((r) => r.messageId)).toEqual(['old']);
    });
  });

  // ---- deleteDlqRecord ------------------------------------------------------

  describe('deleteDlqRecord', () => {
    it('sends DeleteCommand with composed pk and sk', async () => {
      const { store, docSend } = await makeStore();

      await store.deleteDlqRecord('my-dlq', 'msg-xyz', 1_700_000_000_000);

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(DeleteCommand);
      const input = (cmd as any).input;
      expect(input.TableName).toBe(TABLE);
      expect(input.Key.pk).toBe('dlq#my-dlq');
      expect(input.Key.sk).toBe('dlq#0001700000000000#msg-xyz');
    });

    it('propagates DDB errors', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(new Error('ConditionalCheckFailedException'));
      await expect(
        store.deleteDlqRecord('my-dlq', 'msg-xyz', 1_700_000_000_000),
      ).rejects.toThrow('ConditionalCheckFailedException');
    });
  });

  // ---- clearDlqRecords ------------------------------------------------------

  describe('clearDlqRecords', () => {
    it('no-ops when queue is empty (no BatchWrite sent)', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });

      await store.clearDlqRecords('empty-dlq');

      expect(docSend).toHaveBeenCalledTimes(1);
      expect(docSend.mock.calls[0][0]).toBeInstanceOf(QueryCommand);
    });

    it('queries with ProjectionExpression pk, sk then batch-deletes all items', async () => {
      const { store, docSend } = await makeStore();
      const items = [
        { pk: 'dlq#my-dlq', sk: 'dlq#0001700000000001#msg-1' },
        { pk: 'dlq#my-dlq', sk: 'dlq#0001700000000002#msg-2' },
      ];
      docSend
        .mockResolvedValueOnce({ Items: items, LastEvaluatedKey: undefined })
        .mockResolvedValueOnce({});

      await store.clearDlqRecords('my-dlq');

      expect(docSend).toHaveBeenCalledTimes(2);
      const queryCmd = docSend.mock.calls[0][0];
      expect(queryCmd).toBeInstanceOf(QueryCommand);
      expect((queryCmd as any).input.ProjectionExpression).toBe('pk, sk');

      const batchCmd = docSend.mock.calls[1][0];
      expect(batchCmd).toBeInstanceOf(BatchWriteCommand);
      const requests = (batchCmd as any).input.RequestItems[TABLE];
      expect(requests).toHaveLength(2);
      expect(requests[0].DeleteRequest.Key).toEqual(items[0]);
      expect(requests[1].DeleteRequest.Key).toEqual(items[1]);
    });

    it('chunks into groups of 25 when more than 25 items exist', async () => {
      const { store, docSend } = await makeStore();
      const items = Array.from({ length: 30 }, (_, i) => ({
        pk: 'dlq#big-dlq',
        sk: `dlq#0001700000000${String(i).padStart(3, '0')}#msg-${i}`,
      }));
      docSend
        .mockResolvedValueOnce({ Items: items, LastEvaluatedKey: undefined })
        .mockResolvedValue({});

      await store.clearDlqRecords('big-dlq');

      // 1 Query + 2 BatchWrite (25 + 5)
      const batchCalls = docSend.mock.calls.slice(1);
      expect(batchCalls).toHaveLength(2);
      expect((batchCalls[0][0] as any).input.RequestItems[TABLE]).toHaveLength(25);
      expect((batchCalls[1][0] as any).input.RequestItems[TABLE]).toHaveLength(5);
    });

    it('paginates Query over two pages before batch-deleting', async () => {
      const { store, docSend } = await makeStore();
      const page1 = [{ pk: 'dlq#q', sk: 'dlq#0001700000000001#m1' }];
      const page2 = [{ pk: 'dlq#q', sk: 'dlq#0001700000000002#m2' }];
      docSend
        .mockResolvedValueOnce({ Items: page1, LastEvaluatedKey: { pk: 'dlq#q', sk: page1[0].sk } })
        .mockResolvedValueOnce({}) // batch for page1
        .mockResolvedValueOnce({ Items: page2, LastEvaluatedKey: undefined })
        .mockResolvedValueOnce({}); // batch for page2

      await store.clearDlqRecords('q');

      // 2 queries + 2 batch writes = 4 total calls
      expect(docSend).toHaveBeenCalledTimes(4);
      const calls = docSend.mock.calls;
      expect(calls[0][0]).toBeInstanceOf(QueryCommand);
      expect(calls[1][0]).toBeInstanceOf(BatchWriteCommand);
      expect(calls[2][0]).toBeInstanceOf(QueryCommand);
      expect(calls[3][0]).toBeInstanceOf(BatchWriteCommand);
    });
  });

  // ---- putAuditRecord -------------------------------------------------------

  describe('putAuditRecord', () => {
    it('sends a PutCommand with pk=redrive-log#<sourceQueue>', async () => {
      const { store, docSend } = await makeStore();
      const record = makeAuditRecord();

      await store.putAuditRecord(record);

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(PutCommand);
      const item = (cmd as any).input.Item;
      expect(item.pk).toBe('redrive-log#my-dlq');
    });

    it('sk contains 16-digit zero-padded auditAtMs and auditId', async () => {
      const { store, docSend } = await makeStore();
      const record = makeAuditRecord({ auditAtMs: 1_700_000_000_000, auditId: 'audit-xyz' });

      await store.putAuditRecord(record);

      const item = (docSend.mock.calls[0][0] as any).input.Item;
      expect(item.sk).toBe('0001700000000000#audit-xyz');
    });

    it('sets TTL = floor(auditAtMs/1000) + 365 days in seconds', async () => {
      const { store, docSend } = await makeStore();
      const auditAtMs = 1_700_000_000_000;
      const record = makeAuditRecord({ auditAtMs });

      await store.putAuditRecord(record);

      const item = (docSend.mock.calls[0][0] as any).input.Item;
      const expectedTtl = Math.floor(auditAtMs / 1000) + AUDIT_TTL_SECONDS;
      expect(item.ttl).toBe(expectedTtl);
    });

    it('writes all audit record fields into the DDB item', async () => {
      const { store, docSend } = await makeStore();
      const record = makeAuditRecord({ minAgeSeconds: 120 });

      await store.putAuditRecord(record);

      const input = (docSend.mock.calls[0][0] as any).input;
      expect(input.TableName).toBe(TABLE);
      const item = input.Item;
      expect(item.auditId).toBe(record.auditId);
      expect(item.sourceQueue).toBe(record.sourceQueue);
      expect(item.targetQueue).toBe(record.targetQueue);
      expect(item.actor).toBe(record.actor);
      expect(item.requestedMax).toBe(record.requestedMax);
      expect(item.redrivenCount).toBe(record.redrivenCount);
      expect(item.minAgeSeconds).toBe(120);
      expect(item.auditAtMs).toBe(record.auditAtMs);
    });

    it('omits idempotencyKey from the item when not supplied (backward-compatible shape)', async () => {
      const { store, docSend } = await makeStore();
      await store.putAuditRecord(makeAuditRecord());

      const item = (docSend.mock.calls[0][0] as any).input.Item;
      expect('idempotencyKey' in item).toBe(false);
    });

    it('persists idempotencyKey when supplied', async () => {
      const { store, docSend } = await makeStore();
      await store.putAuditRecord(makeAuditRecord({ idempotencyKey: 'k-1' }));

      const item = (docSend.mock.calls[0][0] as any).input.Item;
      expect(item.idempotencyKey).toBe('k-1');
    });
  });

  // ---- listAuditRecords -----------------------------------------------------

  describe('listAuditRecords', () => {
    it('sends QueryCommand with pk=redrive-log#<sourceQueue> and ScanIndexForward=false', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });

      await store.listAuditRecords('my-dlq');

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(QueryCommand);
      const input = (cmd as any).input;
      expect(input.ExpressionAttributeValues[':pk']).toBe('redrive-log#my-dlq');
      expect(input.ScanIndexForward).toBe(false);
    });

    it('maps DDB items to RedriveAuditRecord shape', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [
          {
            auditId: 'au-1',
            sourceQueue: 'my-dlq',
            targetQueue: 'my-source',
            actor: 'admin',
            requestedMax: 50,
            redrivenCount: 42,
            minAgeSeconds: 300,
            auditAtMs: 1_700_000_000_000,
          },
        ],
        LastEvaluatedKey: undefined,
      });

      const result = await store.listAuditRecords('my-dlq');
      expect(result).toHaveLength(1);
      expect(result[0]).toMatchObject({
        auditId: 'au-1',
        sourceQueue: 'my-dlq',
        targetQueue: 'my-source',
        actor: 'admin',
        requestedMax: 50,
        redrivenCount: 42,
        minAgeSeconds: 300,
        auditAtMs: 1_700_000_000_000,
      });
    });

    it('maps minAgeSeconds=undefined when absent in item', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [
          {
            auditId: 'au-2',
            sourceQueue: 'q',
            targetQueue: 't',
            actor: '',
            requestedMax: 0,
            redrivenCount: 0,
            // minAgeSeconds absent
            auditAtMs: 1_000_000,
          },
        ],
        LastEvaluatedKey: undefined,
      });

      const result = await store.listAuditRecords('q');
      expect(result[0].minAgeSeconds).toBeUndefined();
    });

    it('maps idempotencyKey from the item when present', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [
          {
            auditId: 'au-ik',
            sourceQueue: 'q',
            targetQueue: 't',
            actor: '',
            requestedMax: 0,
            redrivenCount: 0,
            auditAtMs: 1_000_000,
            idempotencyKey: 'k-from-ddb',
          },
        ],
        LastEvaluatedKey: undefined,
      });

      const result = await store.listAuditRecords('q');
      expect(result[0].idempotencyKey).toBe('k-from-ddb');
    });

    it('maps idempotencyKey=undefined when absent (legacy items)', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [
          {
            auditId: 'au-legacy',
            sourceQueue: 'q',
            targetQueue: 't',
            actor: '',
            requestedMax: 0,
            redrivenCount: 0,
            auditAtMs: 1_000_000,
          },
        ],
        LastEvaluatedKey: undefined,
      });

      const result = await store.listAuditRecords('q');
      expect(result[0].idempotencyKey).toBeUndefined();
    });

    it('maps minAgeSeconds=0 when item has 0', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [
          {
            auditId: 'au-3',
            sourceQueue: 'q',
            targetQueue: 't',
            actor: '',
            requestedMax: 0,
            redrivenCount: 0,
            minAgeSeconds: 0,
            auditAtMs: 1_000_000,
          },
        ],
        LastEvaluatedKey: undefined,
      });

      const result = await store.listAuditRecords('q');
      expect(result[0].minAgeSeconds).toBe(0);
    });

    it('respects the limit parameter', async () => {
      const { store, docSend } = await makeStore();
      const items = Array.from({ length: 10 }, (_, i) => ({
        auditId: `au-${i}`,
        sourceQueue: 'q',
        targetQueue: 't',
        actor: '',
        requestedMax: 0,
        redrivenCount: 0,
        auditAtMs: 1_700_000_000_000 + i,
      }));
      docSend.mockResolvedValueOnce({ Items: items, LastEvaluatedKey: undefined });

      const result = await store.listAuditRecords('q', 3);
      expect(result).toHaveLength(3);
    });
  });

  // ---- shutdown -------------------------------------------------------------

  describe('shutdown', () => {
    it('resolves without throwing', async () => {
      const { store } = await makeStore();
      await expect(store.shutdown()).resolves.toBeUndefined();
    });
  });
});

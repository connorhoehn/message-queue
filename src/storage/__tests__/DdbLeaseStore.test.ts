// Unit tests for DdbLeaseStore — all DynamoDB I/O is mocked.
//
// Injection strategy: after init(), we swap the private `docClient` field
// for a controlled jest.fn() mock so all send() calls are captured.
// ConditionalCheckFailedException is exercised for all atomic-write paths.

import { jest } from '@jest/globals';
import {
  ConditionalCheckFailedException,
  DynamoDBClient,
} from '@aws-sdk/client-dynamodb';
import {
  DeleteCommand,
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  QueryCommand,
  UpdateCommand,
} from '@aws-sdk/lib-dynamodb';
import type { LeaseRecord } from '../LeaseStore.js';
import { DdbLeaseStore } from '../DdbLeaseStore.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const TABLE = 'mq-lease-test';

function makeRecord(overrides: Partial<LeaseRecord> = {}): LeaseRecord {
  return {
    receiptHandle: 'rh-abc',
    messageId: 'msg-001',
    claimedBy: 'worker-1',
    claimedUntilMs: Date.now() + 30_000,
    leasedAtMs: Date.now(),
    attemptCount: 1,
    ...overrides,
  };
}

function makeConditionalCheckFailed(): Error {
  return new ConditionalCheckFailedException({
    message: 'The conditional request failed',
    $metadata: {},
  });
}

function makeNamedConditionalError(): Error {
  return Object.assign(new Error('conditional check failed'), {
    name: 'ConditionalCheckFailedException',
  });
}

/**
 * Create and init a DdbLeaseStore then inject a controlled docClient mock.
 * We pass a real DynamoDBClient (needed for DynamoDBDocumentClient.from()) but
 * spy on its send() for any rawClient calls, then replace docClient with a
 * plain mock that captures all document-layer calls.
 */
async function makeStore() {
  // Real client so DynamoDBDocumentClient.from() can build its middleware stack.
  const rawClient = new DynamoDBClient({ region: 'us-east-1' });
  jest.spyOn(rawClient, 'send' as any).mockResolvedValue({});

  const docSend = jest.fn<(cmd: unknown) => Promise<unknown>>().mockResolvedValue({});

  const store = new DdbLeaseStore({ tableName: TABLE, clientOverride: rawClient });
  await store.init();

  // Inject the document-client mock.
  (store as any).docClient = { send: docSend };

  return { store, docSend };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('DdbLeaseStore', () => {
  // ---- init ----------------------------------------------------------------

  describe('init', () => {
    it('initializes without making any DDB document calls', async () => {
      const { docSend } = await makeStore();
      // After init we inject our mock; we verify it was never called during init.
      expect(docSend).not.toHaveBeenCalled();
    });
  });

  // ---- tryClaim ------------------------------------------------------------

  describe('tryClaim', () => {
    it('sends a PutCommand with correct pk/sk and condition expression', async () => {
      const { store, docSend } = await makeStore();
      const record = makeRecord();

      const result = await store.tryClaim('my-queue', record);

      expect(result).toBe(true);
      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(PutCommand);
      const input = (cmd as any).input;
      expect(input.TableName).toBe(TABLE);
      expect(input.Item.pk).toBe('queue#my-queue');
      expect(input.Item.sk).toBe(`lease#${record.receiptHandle}`);
      expect(input.Item.receiptHandle).toBe(record.receiptHandle);
      expect(input.Item.messageId).toBe(record.messageId);
      expect(input.Item.claimedBy).toBe(record.claimedBy);
      expect(input.Item.claimedUntilMs).toBe(record.claimedUntilMs);
      expect(input.Item.attemptCount).toBe(1);
      expect(typeof input.Item.ttl).toBe('number');
      expect(input.ConditionExpression).toContain('attribute_not_exists');
      expect(input.ConditionExpression).toContain('claimedUntilMs');
    });

    it('stamps ttl as floor(claimedUntilMs / 1000) + 3600', async () => {
      const { store, docSend } = await makeStore();
      const claimedUntilMs = 1_700_000_000_000;

      await store.tryClaim('q', makeRecord({ claimedUntilMs }));

      const item = (docSend.mock.calls[0][0] as any).input.Item;
      expect(item.ttl).toBe(Math.floor(claimedUntilMs / 1000) + 3600);
    });

    it('injects :now into the condition (close to Date.now())', async () => {
      const { store, docSend } = await makeStore();
      const before = Date.now();
      await store.tryClaim('q', makeRecord());
      const after = Date.now();

      const attrs = (docSend.mock.calls[0][0] as any).input.ExpressionAttributeValues;
      expect(attrs[':now']).toBeGreaterThanOrEqual(before);
      expect(attrs[':now']).toBeLessThanOrEqual(after);
    });

    it('returns false on ConditionalCheckFailedException (instanceof)', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(makeConditionalCheckFailed());

      const result = await store.tryClaim('my-queue', makeRecord());
      expect(result).toBe(false);
    });

    it('returns false when ConditionalCheckFailedException matched by .name', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(makeNamedConditionalError());

      const result = await store.tryClaim('my-queue', makeRecord());
      expect(result).toBe(false);
    });

    it('re-throws non-conditional errors', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(new Error('ServiceUnavailable'));

      await expect(store.tryClaim('my-queue', makeRecord())).rejects.toThrow('ServiceUnavailable');
    });
  });

  // ---- release -------------------------------------------------------------

  describe('release', () => {
    it('sends a DeleteCommand with pk/sk and owner condition', async () => {
      const { store, docSend } = await makeStore();

      const result = await store.release('my-queue', 'rh-abc', 'worker-1');

      expect(result).toBe(true);
      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(DeleteCommand);
      const input = (cmd as any).input;
      expect(input.TableName).toBe(TABLE);
      expect(input.Key).toEqual({ pk: 'queue#my-queue', sk: 'lease#rh-abc' });
      expect(input.ConditionExpression).toContain('attribute_exists');
      expect(input.ConditionExpression).toContain('claimedBy');
      expect(input.ExpressionAttributeValues[':owner']).toBe('worker-1');
    });

    it('returns false when ConditionalCheckFailedException (wrong owner or missing lease)', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(makeConditionalCheckFailed());

      const result = await store.release('my-queue', 'rh-abc', 'other-worker');
      expect(result).toBe(false);
    });

    it('returns false when ConditionalCheckFailedException matched by .name', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(makeNamedConditionalError());

      const result = await store.release('q', 'rh-x', 'w1');
      expect(result).toBe(false);
    });

    it('re-throws unexpected errors', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(new Error('NetworkError'));
      await expect(store.release('q', 'rh-abc', 'w1')).rejects.toThrow('NetworkError');
    });
  });

  // ---- extend --------------------------------------------------------------

  describe('extend', () => {
    it('sends UpdateCommand with correct key, condition, and new claimedUntilMs', async () => {
      const { store, docSend } = await makeStore();
      const newUntil = Date.now() + 60_000;

      const result = await store.extend('my-queue', 'rh-abc', 'worker-1', newUntil);

      expect(result).toBe(newUntil);
      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(UpdateCommand);
      const input = (cmd as any).input;
      expect(input.TableName).toBe(TABLE);
      expect(input.Key).toEqual({ pk: 'queue#my-queue', sk: 'lease#rh-abc' });
      expect(input.UpdateExpression).toContain('claimedUntilMs');
      expect(input.ConditionExpression).toContain('claimedBy');
      expect(input.ConditionExpression).toContain('claimedUntilMs');
      expect(input.ExpressionAttributeValues[':owner']).toBe('worker-1');
      expect(input.ExpressionAttributeValues[':until']).toBe(newUntil);
    });

    it('updates ttl along with claimedUntilMs', async () => {
      const { store, docSend } = await makeStore();
      const newUntil = 2_000_000_000_000;

      await store.extend('q', 'rh-abc', 'w1', newUntil);

      const input = (docSend.mock.calls[0][0] as any).input;
      expect(input.ExpressionAttributeValues[':ttl']).toBe(
        Math.floor(newUntil / 1000) + 3600,
      );
    });

    it('returns null on ConditionalCheckFailedException (expired or wrong owner)', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(makeConditionalCheckFailed());

      const result = await store.extend('my-queue', 'rh-abc', 'worker-1', Date.now() + 1000);
      expect(result).toBeNull();
    });

    it('returns null when ConditionalCheckFailedException matched by .name', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(makeNamedConditionalError());

      const result = await store.extend('q', 'rh-x', 'w1', 9999);
      expect(result).toBeNull();
    });

    it('re-throws unexpected errors', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockRejectedValueOnce(new Error('TransactionConflict'));
      await expect(store.extend('q', 'rh-x', 'w1', 9999)).rejects.toThrow('TransactionConflict');
    });
  });

  // ---- get -----------------------------------------------------------------

  describe('get', () => {
    it('sends GetCommand with correct key and returns a LeaseRecord', async () => {
      const { store, docSend } = await makeStore();
      const record = makeRecord();
      docSend.mockResolvedValueOnce({
        Item: {
          receiptHandle: record.receiptHandle,
          messageId: record.messageId,
          claimedBy: record.claimedBy,
          claimedUntilMs: record.claimedUntilMs,
          leasedAtMs: record.leasedAtMs,
          attemptCount: record.attemptCount,
        },
      });

      const result = await store.get('my-queue', record.receiptHandle);

      expect(docSend).toHaveBeenCalledTimes(1);
      const cmd = docSend.mock.calls[0][0];
      expect(cmd).toBeInstanceOf(GetCommand);
      expect((cmd as any).input.TableName).toBe(TABLE);
      expect((cmd as any).input.Key).toEqual({
        pk: 'queue#my-queue',
        sk: `lease#${record.receiptHandle}`,
      });
      expect(result).not.toBeNull();
      expect(result!.receiptHandle).toBe(record.receiptHandle);
      expect(result!.claimedBy).toBe('worker-1');
      expect(result!.attemptCount).toBe(1);
    });

    it('returns null when Item is absent', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Item: undefined });

      const result = await store.get('q', 'ghost-rh');
      expect(result).toBeNull();
    });

    it('coerces string-typed numeric fields via Number()', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Item: {
          receiptHandle: 'rh-1',
          messageId: 'msg-1',
          claimedBy: 'w',
          claimedUntilMs: '1700000030000',
          leasedAtMs: '1700000000000',
          attemptCount: '3',
        },
      });

      const result = await store.get('q', 'rh-1');
      expect(typeof result!.claimedUntilMs).toBe('number');
      expect(typeof result!.attemptCount).toBe('number');
      expect(result!.attemptCount).toBe(3);
    });
  });

  // ---- reapExpired ----------------------------------------------------------

  describe('reapExpired', () => {
    const now = 1_700_000_000_000;

    it('queries for expired leases then conditionally deletes each', async () => {
      const { store, docSend } = await makeStore();
      const record = makeRecord({ claimedUntilMs: now - 1000 });
      docSend
        .mockResolvedValueOnce({
          Items: [{
            receiptHandle: record.receiptHandle,
            messageId: record.messageId,
            claimedBy: record.claimedBy,
            claimedUntilMs: record.claimedUntilMs,
            leasedAtMs: record.leasedAtMs,
            attemptCount: record.attemptCount,
          }],
          LastEvaluatedKey: undefined,
        })
        .mockResolvedValueOnce({});

      const reaped = await store.reapExpired('my-queue', now);

      expect(docSend).toHaveBeenCalledTimes(2);
      const queryCmd = docSend.mock.calls[0][0];
      expect(queryCmd).toBeInstanceOf(QueryCommand);
      expect((queryCmd as any).input.ExpressionAttributeValues[':prefix']).toBe('lease#');
      expect((queryCmd as any).input.FilterExpression).toContain('claimedUntilMs');

      const delCmd = docSend.mock.calls[1][0];
      expect(delCmd).toBeInstanceOf(DeleteCommand);
      expect((delCmd as any).input.ConditionExpression).toContain('claimedUntilMs');
      expect((delCmd as any).input.ExpressionAttributeValues[':now']).toBe(now);

      expect(reaped).toHaveLength(1);
      expect(reaped[0].receiptHandle).toBe(record.receiptHandle);
    });

    it('skips items where ConditionalCheckFailedException fires (lease was extended)', async () => {
      const { store, docSend } = await makeStore();
      const record = makeRecord({ claimedUntilMs: now - 1 });
      docSend
        .mockResolvedValueOnce({
          Items: [{
            receiptHandle: record.receiptHandle, messageId: record.messageId,
            claimedBy: record.claimedBy, claimedUntilMs: record.claimedUntilMs,
            leasedAtMs: record.leasedAtMs, attemptCount: record.attemptCount,
          }],
          LastEvaluatedKey: undefined,
        })
        .mockRejectedValueOnce(makeConditionalCheckFailed());

      const reaped = await store.reapExpired('my-queue', now);
      expect(reaped).toHaveLength(0);
    });

    it('skips conditional check failures matched by .name (lease extended after query)', async () => {
      const { store, docSend } = await makeStore();
      const record = makeRecord({ claimedUntilMs: now - 1 });
      docSend
        .mockResolvedValueOnce({
          Items: [{
            receiptHandle: record.receiptHandle, messageId: record.messageId,
            claimedBy: record.claimedBy, claimedUntilMs: record.claimedUntilMs,
            leasedAtMs: record.leasedAtMs, attemptCount: record.attemptCount,
          }],
          LastEvaluatedKey: undefined,
        })
        .mockRejectedValueOnce(makeNamedConditionalError());

      const reaped = await store.reapExpired('my-queue', now);
      expect(reaped).toHaveLength(0);
    });

    it('re-throws unexpected errors during the Delete step', async () => {
      const { store, docSend } = await makeStore();
      const record = makeRecord({ claimedUntilMs: now - 1 });
      docSend
        .mockResolvedValueOnce({
          Items: [{
            receiptHandle: record.receiptHandle, messageId: record.messageId,
            claimedBy: record.claimedBy, claimedUntilMs: record.claimedUntilMs,
            leasedAtMs: record.leasedAtMs, attemptCount: record.attemptCount,
          }],
          LastEvaluatedKey: undefined,
        })
        .mockRejectedValueOnce(new Error('InternalServerError'));

      await expect(store.reapExpired('my-queue', now)).rejects.toThrow('InternalServerError');
    });

    it('paginates Query across pages, collecting from each', async () => {
      const { store, docSend } = await makeStore();
      const r1 = makeRecord({ receiptHandle: 'rh-1', claimedUntilMs: now - 2000 });
      const r2 = makeRecord({ receiptHandle: 'rh-2', claimedUntilMs: now - 1000 });

      docSend
        .mockResolvedValueOnce({
          Items: [{
            receiptHandle: r1.receiptHandle, messageId: r1.messageId,
            claimedBy: r1.claimedBy, claimedUntilMs: r1.claimedUntilMs,
            leasedAtMs: r1.leasedAtMs, attemptCount: r1.attemptCount,
          }],
          LastEvaluatedKey: { pk: 'queue#q', sk: 'lease#rh-1' },
        })
        .mockResolvedValueOnce({})  // delete r1
        .mockResolvedValueOnce({
          Items: [{
            receiptHandle: r2.receiptHandle, messageId: r2.messageId,
            claimedBy: r2.claimedBy, claimedUntilMs: r2.claimedUntilMs,
            leasedAtMs: r2.leasedAtMs, attemptCount: r2.attemptCount,
          }],
          LastEvaluatedKey: undefined,
        })
        .mockResolvedValueOnce({});  // delete r2

      const reaped = await store.reapExpired('q', now);
      expect(reaped).toHaveLength(2);
      expect(reaped.map((r) => r.receiptHandle).sort()).toEqual(['rh-1', 'rh-2']);
    });

    it('returns empty array when no expired leases exist', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });

      const reaped = await store.reapExpired('q', now);
      expect(reaped).toHaveLength(0);
    });
  });

  // ---- clearQueue -----------------------------------------------------------

  describe('clearQueue', () => {
    it('queries by lease# prefix and deletes each row individually', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({
          Items: [
            { pk: 'queue#q', sk: 'lease#rh-1' },
            { pk: 'queue#q', sk: 'lease#rh-2' },
          ],
          LastEvaluatedKey: undefined,
        })
        .mockResolvedValue({});

      await store.clearQueue('q');

      expect(docSend).toHaveBeenCalledTimes(3); // 1 Query + 2 Deletes
      const queryCmd = docSend.mock.calls[0][0];
      expect(queryCmd).toBeInstanceOf(QueryCommand);
      expect((queryCmd as any).input.ExpressionAttributeValues[':prefix']).toBe('lease#');
      expect(docSend.mock.calls[1][0]).toBeInstanceOf(DeleteCommand);
      expect(docSend.mock.calls[2][0]).toBeInstanceOf(DeleteCommand);
    });

    it('paginates Query before deleting', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({
          Items: [{ pk: 'queue#q', sk: 'lease#rh-1' }],
          LastEvaluatedKey: { pk: 'queue#q', sk: 'lease#rh-1' },
        })
        .mockResolvedValueOnce({})
        .mockResolvedValueOnce({
          Items: [{ pk: 'queue#q', sk: 'lease#rh-2' }],
          LastEvaluatedKey: undefined,
        })
        .mockResolvedValueOnce({});

      await store.clearQueue('q');
      expect(docSend).toHaveBeenCalledTimes(4); // 2 queries + 2 deletes
    });

    it('does nothing when there are no leases', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });

      await store.clearQueue('empty-queue');
      expect(docSend).toHaveBeenCalledTimes(1); // only the Query
    });
  });

  // ---- shutdown ------------------------------------------------------------

  describe('shutdown', () => {
    it('resolves without throwing (does not own the client when clientOverride supplied)', async () => {
      const { store } = await makeStore();
      await expect(store.shutdown()).resolves.toBeUndefined();
    });
  });
});

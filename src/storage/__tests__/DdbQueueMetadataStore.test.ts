// Unit tests for DdbQueueMetadataStore.
//
// Mock strategy: real DynamoDBClient → DynamoDBDocumentClient.from() builds
// its middleware stack, then after init() replace the private docClient with
// a plain { send: jest.fn() } mock.

import { jest } from '@jest/globals';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  DeleteCommand,
  GetCommand,
  PutCommand,
  ScanCommand,
} from '@aws-sdk/lib-dynamodb';
import type { QueueConfiguration } from '../../types/index.js';
import { DdbQueueMetadataStore } from '../DdbQueueMetadataStore.js';

const TABLE = 'mq-test';

async function makeStore() {
  const rawClient = new DynamoDBClient({ region: 'us-east-1' });
  const docSend = jest.fn<(cmd: unknown) => Promise<unknown>>().mockResolvedValue({});
  const store = new DdbQueueMetadataStore({ tableName: TABLE, clientOverride: rawClient });
  await store.init();
  (store as any).docClient = { send: docSend };
  return { store, docSend };
}

function makeConfig(name = 'my-queue'): QueueConfiguration {
  return {
    queue_name: name,
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 345600,
    max_message_size_bytes: 262144,
    receive_wait_time_seconds: 0,
    delay_seconds: 0,
    fifo_queue: false,
    content_based_deduplication: false,
  };
}

// ---------------------------------------------------------------------------

describe('DdbQueueMetadataStore', () => {
  // ---- put -----------------------------------------------------------------

  describe('put', () => {
    it('sends GetCommand first to preserve createdAtMs, then PutCommand', async () => {
      const { store, docSend } = await makeStore();
      // First call is Get (no existing item), second is Put
      docSend
        .mockResolvedValueOnce({ Item: undefined }) // get → null (new queue)
        .mockResolvedValueOnce({}); // put
      await store.put(makeConfig());
      expect(docSend).toHaveBeenCalledTimes(2);
      expect(docSend.mock.calls[0][0]).toBeInstanceOf(GetCommand);
      expect(docSend.mock.calls[1][0]).toBeInstanceOf(PutCommand);
    });

    it('uses pk = queue#<queueName>, sk = config', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Item: undefined }).mockResolvedValueOnce({});
      await store.put(makeConfig('orders'));
      const putCmd = docSend.mock.calls[1][0] as InstanceType<typeof PutCommand>;
      expect(putCmd.input.Item!.pk).toBe('queue#orders');
      expect(putCmd.input.Item!.sk).toBe('config');
    });

    it('preserves createdAtMs from existing item on overwrite', async () => {
      const { store, docSend } = await makeStore();
      const existingCreatedAt = 1234567890;
      const existingItem = {
        pk: 'queue#my-queue',
        sk: 'config',
        queue_name: 'my-queue',
        config: makeConfig(),
        created_at_ms: existingCreatedAt,
        updated_at_ms: existingCreatedAt,
      };
      docSend
        .mockResolvedValueOnce({ Item: existingItem }) // get → existing
        .mockResolvedValueOnce({}); // put
      await store.put(makeConfig());
      const putCmd = docSend.mock.calls[1][0] as InstanceType<typeof PutCommand>;
      expect(putCmd.input.Item!.created_at_ms).toBe(existingCreatedAt);
    });

    it('sets created_at_ms to now when creating a new queue', async () => {
      const { store, docSend } = await makeStore();
      const before = Date.now();
      docSend.mockResolvedValueOnce({ Item: undefined }).mockResolvedValueOnce({});
      await store.put(makeConfig('new-queue'));
      const after = Date.now();
      const putCmd = docSend.mock.calls[1][0] as InstanceType<typeof PutCommand>;
      expect(putCmd.input.Item!.created_at_ms).toBeGreaterThanOrEqual(before);
      expect(putCmd.input.Item!.created_at_ms).toBeLessThanOrEqual(after);
    });

    it('sets visibility_timeout_s and retention_s fields', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Item: undefined }).mockResolvedValueOnce({});
      const cfg = makeConfig();
      await store.put(cfg);
      const putCmd = docSend.mock.calls[1][0] as InstanceType<typeof PutCommand>;
      expect(putCmd.input.Item!.visibility_timeout_s).toBe(cfg.visibility_timeout_seconds);
      expect(putCmd.input.Item!.retention_s).toBe(cfg.message_retention_period_seconds);
    });
  });

  // ---- get -----------------------------------------------------------------

  describe('get', () => {
    it('returns null when Item is absent', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Item: undefined });
      const result = await store.get('missing-queue');
      expect(result).toBeNull();
    });

    it('sends GetCommand with pk = queue#<queueName> and sk = config', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Item: undefined });
      await store.get('my-queue');
      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof GetCommand>;
      expect(cmd).toBeInstanceOf(GetCommand);
      expect(cmd.input.Key).toEqual({ pk: 'queue#my-queue', sk: 'config' });
    });

    it('returns QueueMetadataRecord when Item is present', async () => {
      const { store, docSend } = await makeStore();
      const cfg = makeConfig('orders');
      docSend.mockResolvedValueOnce({
        Item: {
          queue_name: 'orders',
          config: cfg,
          created_at_ms: 1000,
          updated_at_ms: 2000,
        },
      });
      const result = await store.get('orders');
      expect(result).not.toBeNull();
      expect(result!.queueName).toBe('orders');
      expect(result!.createdAtMs).toBe(1000);
      expect(result!.updatedAtMs).toBe(2000);
    });

    it('parses config from JSON string when stored as string', async () => {
      const { store, docSend } = await makeStore();
      const cfg = makeConfig('json-queue');
      docSend.mockResolvedValueOnce({
        Item: {
          queue_name: 'json-queue',
          config: JSON.stringify(cfg), // string form
          created_at_ms: 0,
          updated_at_ms: 0,
        },
      });
      const result = await store.get('json-queue');
      expect(result!.config.queue_name).toBe('json-queue');
    });
  });

  // ---- listQueueNames ------------------------------------------------------

  describe('listQueueNames', () => {
    it('sends ScanCommand with filter sk = config', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });
      await store.listQueueNames();
      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof ScanCommand>;
      expect(cmd).toBeInstanceOf(ScanCommand);
      expect(cmd.input.FilterExpression).toContain(':cfg');
      expect(cmd.input.ExpressionAttributeValues![':cfg']).toBe('config');
    });

    it('returns empty array when no queues', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });
      const result = await store.listQueueNames();
      expect(result).toEqual([]);
    });

    it('collects queue_name from items', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [
          { queue_name: 'q1', pk: 'queue#q1' },
          { queue_name: 'q2', pk: 'queue#q2' },
        ],
        LastEvaluatedKey: undefined,
      });
      const result = await store.listQueueNames();
      expect(result).toEqual(['q1', 'q2']);
    });

    it('falls back to pk prefix when queue_name absent', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({
        Items: [{ pk: 'queue#fallback-q' }],
        LastEvaluatedKey: undefined,
      });
      const result = await store.listQueueNames();
      expect(result).toContain('fallback-q');
    });

    it('paginates across multiple pages', async () => {
      const { store, docSend } = await makeStore();
      docSend
        .mockResolvedValueOnce({ Items: [{ queue_name: 'q1', pk: 'queue#q1' }], LastEvaluatedKey: { pk: 'x' } })
        .mockResolvedValueOnce({ Items: [{ queue_name: 'q2', pk: 'queue#q2' }], LastEvaluatedKey: undefined });
      const result = await store.listQueueNames();
      expect(result).toEqual(['q1', 'q2']);
      expect(docSend).toHaveBeenCalledTimes(2);
    });
  });

  // ---- list ----------------------------------------------------------------

  describe('list', () => {
    it('returns full QueueMetadataRecord objects', async () => {
      const { store, docSend } = await makeStore();
      const cfg = makeConfig('my-queue');
      docSend.mockResolvedValueOnce({
        Items: [{ queue_name: 'my-queue', config: cfg, created_at_ms: 100, updated_at_ms: 200 }],
        LastEvaluatedKey: undefined,
      });
      const result = await store.list();
      expect(result).toHaveLength(1);
      expect(result[0]!.queueName).toBe('my-queue');
      expect(result[0]!.createdAtMs).toBe(100);
    });

    it('returns empty array when no queues', async () => {
      const { store, docSend } = await makeStore();
      docSend.mockResolvedValueOnce({ Items: [], LastEvaluatedKey: undefined });
      const result = await store.list();
      expect(result).toEqual([]);
    });
  });

  // ---- delete --------------------------------------------------------------

  describe('delete', () => {
    it('sends DeleteCommand with pk = queue#<name> and sk = config', async () => {
      const { store, docSend } = await makeStore();
      await store.delete('my-queue');
      const cmd = docSend.mock.calls[0][0] as InstanceType<typeof DeleteCommand>;
      expect(cmd).toBeInstanceOf(DeleteCommand);
      expect(cmd.input.Key).toEqual({ pk: 'queue#my-queue', sk: 'config' });
      expect(cmd.input.TableName).toBe(TABLE);
    });
  });
});

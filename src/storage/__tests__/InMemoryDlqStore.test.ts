// Unit tests for InMemoryDlqStore. Covers the basic round-trip
// guarantees and the P4.3 `eventDeclaration` field carry-through.

import { InMemoryDlqStore } from '../InMemoryDlqStore.js';
import type { DlqRecord, RedriveAuditRecord } from '../DlqStore.js';

describe('InMemoryDlqStore', () => {
  let store: InMemoryDlqStore;

  beforeEach(async () => {
    store = new InMemoryDlqStore();
    await store.init();
  });

  afterEach(async () => {
    await store.shutdown();
  });

  it('round-trips a DLQ record', async () => {
    const record: DlqRecord = {
      messageId: 'm1',
      queueName: 'dlq-a',
      sourceQueue: 'src-a',
      payload: '{"hello":"world"}',
      error: 'boom',
      attempts: 3,
      deadAtMs: 1000,
    };
    await store.putDlqRecord(record);
    const got = await store.listDlqRecords('dlq-a');
    expect(got).toHaveLength(1);
    expect(got[0]).toMatchObject(record);
    expect(got[0].eventDeclaration).toBeUndefined();
  });

  it('preserves eventDeclaration when present (P4.3)', async () => {
    const record: DlqRecord = {
      messageId: 'm2',
      queueName: 'dlq-b',
      sourceQueue: 'src-b',
      payload: '{}',
      error: 'boom',
      attempts: 5,
      deadAtMs: 2000,
      eventDeclaration: { name: 'user.created', version: 3 },
    };
    await store.putDlqRecord(record);
    const got = await store.listDlqRecords('dlq-b');
    expect(got).toHaveLength(1);
    expect(got[0].eventDeclaration).toEqual({ name: 'user.created', version: 3 });
  });

  it('preserves eventDeclaration without version (P4.3)', async () => {
    const record: DlqRecord = {
      messageId: 'm3',
      queueName: 'dlq-c',
      sourceQueue: 'src-c',
      payload: '{}',
      error: 'boom',
      attempts: 5,
      deadAtMs: 3000,
      eventDeclaration: { name: 'order.placed' },
    };
    await store.putDlqRecord(record);
    const got = await store.listDlqRecords('dlq-c');
    expect(got[0].eventDeclaration).toEqual({ name: 'order.placed' });
    expect(got[0].eventDeclaration?.version).toBeUndefined();
  });

  it('returns DLQ records newest-first', async () => {
    await store.putDlqRecord({
      messageId: 'older',
      queueName: 'dlq-d',
      sourceQueue: 'src-d',
      payload: '{}',
      error: 'e',
      attempts: 1,
      deadAtMs: 1000,
    });
    await store.putDlqRecord({
      messageId: 'newer',
      queueName: 'dlq-d',
      sourceQueue: 'src-d',
      payload: '{}',
      error: 'e',
      attempts: 1,
      deadAtMs: 2000,
    });
    const got = await store.listDlqRecords('dlq-d');
    expect(got.map((r) => r.messageId)).toEqual(['newer', 'older']);
  });

  it('applies minAgeSeconds filter', async () => {
    const now = Date.now();
    await store.putDlqRecord({
      messageId: 'fresh',
      queueName: 'dlq-e',
      sourceQueue: 'src-e',
      payload: '{}',
      error: 'e',
      attempts: 1,
      deadAtMs: now,
    });
    await store.putDlqRecord({
      messageId: 'aged',
      queueName: 'dlq-e',
      sourceQueue: 'src-e',
      payload: '{}',
      error: 'e',
      attempts: 1,
      deadAtMs: now - 10_000,
    });
    const got = await store.listDlqRecords('dlq-e', { minAgeSeconds: 5 });
    expect(got.map((r) => r.messageId)).toEqual(['aged']);
  });

  it('deletes a DLQ record by id', async () => {
    await store.putDlqRecord({
      messageId: 'gone',
      queueName: 'dlq-f',
      sourceQueue: 'src-f',
      payload: '{}',
      error: 'e',
      attempts: 1,
      deadAtMs: 1000,
    });
    await store.deleteDlqRecord('dlq-f', 'gone', 1000);
    const got = await store.listDlqRecords('dlq-f');
    expect(got).toHaveLength(0);
  });

  it('clears all DLQ records for a queue', async () => {
    await store.putDlqRecord({
      messageId: 'a',
      queueName: 'dlq-g',
      sourceQueue: 'src-g',
      payload: '{}',
      error: 'e',
      attempts: 1,
      deadAtMs: 1000,
    });
    await store.putDlqRecord({
      messageId: 'b',
      queueName: 'dlq-g',
      sourceQueue: 'src-g',
      payload: '{}',
      error: 'e',
      attempts: 1,
      deadAtMs: 2000,
    });
    await store.clearDlqRecords('dlq-g');
    expect(await store.listDlqRecords('dlq-g')).toHaveLength(0);
  });

  it('round-trips audit records', async () => {
    const audit: RedriveAuditRecord = {
      auditId: 'a1',
      sourceQueue: 'src-h',
      targetQueue: 'tgt-h',
      actor: 'tester',
      requestedMax: 10,
      redrivenCount: 7,
      auditAtMs: 5000,
    };
    await store.putAuditRecord(audit);
    const got = await store.listAuditRecords('src-h');
    expect(got).toEqual([audit]);
  });
});

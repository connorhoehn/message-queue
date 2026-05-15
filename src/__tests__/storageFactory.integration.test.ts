// Integration tests: verify that createLeaseStore() + createDlqStore() from
// QueueStorageFactory wire correctly into QueueService so that:
//   1. After receiveMessage, the leaseStore holds an active lease record.
//   2. After a message exceeds maxReceiveCount, the dlqStore holds a DLQ row.
//
// All stores are created with `forceNew: true` to get fresh instances that
// are independent of any process-level singleton cache.

import { QueueService } from '../services/QueueService.js';
import {
  createLeaseStore,
  createDlqStore,
  createMessageStore,
  createQueueMetadataStore,
} from '../storage/QueueStorageFactory.js';

// Use the 'memory' kind explicitly so these tests run without any DDB
// infrastructure — they exercise the wiring, not the DDB adapter.
const STORE_KIND = 'memory' as const;

async function makeService(): Promise<QueueService> {
  const messageStore = await createMessageStore({ kind: STORE_KIND, forceNew: true });
  const leaseStore = await createLeaseStore({ kind: STORE_KIND, forceNew: true });
  const dlqStore = await createDlqStore({ kind: STORE_KIND, forceNew: true });
  const queueMetadataStore = await createQueueMetadataStore({ kind: STORE_KIND, forceNew: true });

  return new QueueService({ messageStore, leaseStore, dlqStore, queueMetadataStore });
}

describe('QueueStorageFactory integration — lease store', () => {
  it('leaseStore holds an active lease after receiveMessage', async () => {
    const leaseStore = await createLeaseStore({ kind: STORE_KIND, forceNew: true });
    const messageStore = await createMessageStore({ kind: STORE_KIND, forceNew: true });
    const dlqStore = await createDlqStore({ kind: STORE_KIND, forceNew: true });
    const queueMetadataStore = await createQueueMetadataStore({ kind: STORE_KIND, forceNew: true });

    const svc = new QueueService({ messageStore, leaseStore, dlqStore, queueMetadataStore });

    await svc.createQueue({ queue_name: 'lease-test-q', configuration: {} });
    await svc.sendMessage({ queue_name: 'lease-test-q', message_body: 'hello' });

    const receiveResponse = await svc.receiveMessage({ queue_name: 'lease-test-q' });
    expect(receiveResponse.messages).toHaveLength(1);

    const { receipt_handle } = receiveResponse.messages[0];

    // The leaseStore should now hold an entry for this receipt handle.
    const record = await leaseStore.get('lease-test-q', receipt_handle);
    expect(record).not.toBeNull();
    expect(record!.receiptHandle).toBe(receipt_handle);
    expect(record!.claimedUntilMs).toBeGreaterThan(Date.now());
    expect(record!.attemptCount).toBe(1);
  });

  it('leaseStore lease is released after deleteMessage', async () => {
    const leaseStore = await createLeaseStore({ kind: STORE_KIND, forceNew: true });
    const svc = new QueueService({ leaseStore });

    await svc.createQueue({ queue_name: 'lease-delete-q', configuration: {} });
    await svc.sendMessage({ queue_name: 'lease-delete-q', message_body: 'to-ack' });

    const { messages } = await svc.receiveMessage({ queue_name: 'lease-delete-q' });
    const { receipt_handle } = messages[0];

    // Verify the lease exists before delete.
    const before = await leaseStore.get('lease-delete-q', receipt_handle);
    expect(before).not.toBeNull();

    await svc.deleteMessage({ queue_name: 'lease-delete-q', receipt_handle });

    // Verify the lease was released.
    const after = await leaseStore.get('lease-delete-q', receipt_handle);
    expect(after).toBeNull();
  });

  it('leaseStore correctly reflects attemptCount across multiple receives', async () => {
    const leaseStore = await createLeaseStore({ kind: STORE_KIND, forceNew: true });
    const svc = new QueueService({
      leaseStore,
      // Very short visibility so the message becomes available again quickly.
    });

    await svc.createQueue({
      queue_name: 'attempt-count-q',
      configuration: { visibility_timeout_seconds: 0 },
    });
    await svc.sendMessage({ queue_name: 'attempt-count-q', message_body: 'retry-me' });

    // First receive — attemptCount should be 1.
    const r1 = await svc.receiveMessage({ queue_name: 'attempt-count-q' });
    expect(r1.messages).toHaveLength(1);
    const rec1 = await leaseStore.get('attempt-count-q', r1.messages[0].receipt_handle);
    expect(rec1?.attemptCount).toBe(1);

    // Wait briefly for the 0-second visibility to expire and be reclaimed.
    await new Promise((resolve) => setTimeout(resolve, 1200));

    // Second receive — new lease with attemptCount 2.
    const r2 = await svc.receiveMessage({ queue_name: 'attempt-count-q' });
    expect(r2.messages).toHaveLength(1);
    const rec2 = await leaseStore.get('attempt-count-q', r2.messages[0].receipt_handle);
    expect(rec2?.attemptCount).toBe(2);
  });
});

describe('QueueStorageFactory integration — DLQ store', () => {
  it('dlqStore holds a record after a message exceeds maxReceiveCount', async () => {
    const dlqStore = await createDlqStore({ kind: STORE_KIND, forceNew: true });
    const svc = new QueueService({ dlqStore });

    // Main queue: maxReceiveCount = 2, visibility = 0 so messages re-appear
    // immediately and can be received without real-time waits.
    await svc.createQueue({
      queue_name: 'dlq-main',
      configuration: {
        visibility_timeout_seconds: 0,
        redrive_policy: {
          dead_letter_target_arn: 'arn:message-queue:queue:dlq-dest',
          max_receive_count: 2,
        },
      },
    });
    await svc.createQueue({ queue_name: 'dlq-dest', configuration: {} });

    await svc.sendMessage({ queue_name: 'dlq-main', message_body: 'poison' });

    // Receive 3 times (exceeds max_receive_count of 2).
    for (let i = 0; i < 3; i++) {
      await svc.receiveMessage({ queue_name: 'dlq-main' });
      if (i < 2) {
        // Let the 0-second lease expire before the next attempt.
        await new Promise((resolve) => setTimeout(resolve, 1200));
      }
    }

    // Give the async DLQ callback a tick to complete.
    await new Promise((resolve) => setTimeout(resolve, 50));

    // The dlqStore must have a record for the DLQ destination queue.
    const records = await dlqStore.listDlqRecords('dlq-dest');
    expect(records.length).toBeGreaterThanOrEqual(1);
    expect(records[0].sourceQueue).toBe('dlq-main');
    expect(records[0].queueName).toBe('dlq-dest');
    expect(records[0].error).toMatch(/max receive count/i);
  });

  it('dlqStore record is removed after redrive', async () => {
    const dlqStore = await createDlqStore({ kind: STORE_KIND, forceNew: true });
    const svc = new QueueService({ dlqStore });

    await svc.createQueue({
      queue_name: 'rdrive-main',
      configuration: {
        visibility_timeout_seconds: 0,
        redrive_policy: {
          dead_letter_target_arn: 'arn:message-queue:queue:rdrive-dlq',
          max_receive_count: 1,
        },
      },
    });
    await svc.createQueue({ queue_name: 'rdrive-dlq', configuration: {} });
    await svc.createQueue({ queue_name: 'rdrive-target', configuration: {} });

    await svc.sendMessage({ queue_name: 'rdrive-main', message_body: 'to-dlq' });

    // Exceed max receive count.
    await svc.receiveMessage({ queue_name: 'rdrive-main' });
    await new Promise((resolve) => setTimeout(resolve, 1200));
    await svc.receiveMessage({ queue_name: 'rdrive-main' });
    await new Promise((resolve) => setTimeout(resolve, 50));

    // Confirm DLQ record exists.
    const before = await dlqStore.listDlqRecords('rdrive-dlq');
    expect(before.length).toBeGreaterThanOrEqual(1);

    // Redrive from DLQ to target.
    await svc.redriveMessages({
      source_queue_name: 'rdrive-dlq',
      target_queue_name: 'rdrive-target',
    });

    // DLQ record should be cleaned up.
    const after = await dlqStore.listDlqRecords('rdrive-dlq');
    expect(after).toHaveLength(0);
  });

  it('dlqStore records an audit entry on redrive', async () => {
    const dlqStore = await createDlqStore({ kind: STORE_KIND, forceNew: true });
    const svc = new QueueService({ dlqStore });

    await svc.createQueue({ queue_name: 'audit-src', configuration: {} });
    await svc.createQueue({ queue_name: 'audit-dst', configuration: {} });

    // Redrive with no messages — still writes an audit row.
    await svc.redriveMessages({
      source_queue_name: 'audit-src',
      target_queue_name: 'audit-dst',
      actor: 'test-actor',
    });

    const audits = await dlqStore.listAuditRecords('audit-src');
    expect(audits).toHaveLength(1);
    expect(audits[0].actor).toBe('test-actor');
    expect(audits[0].sourceQueue).toBe('audit-src');
    expect(audits[0].targetQueue).toBe('audit-dst');
  });
});

describe('QueueStorageFactory integration — factory wiring end-to-end', () => {
  it('QueueService built from factory stores (memory kind) operates correctly', async () => {
    const svc = await makeService();

    await svc.createQueue({ queue_name: 'factory-q', configuration: {} });
    const send = await svc.sendMessage({ queue_name: 'factory-q', message_body: 'factory-test' });
    expect(send.message_id).toBeTruthy();

    const recv = await svc.receiveMessage({ queue_name: 'factory-q' });
    expect(recv.messages).toHaveLength(1);
    expect(recv.messages[0].body).toBe('factory-test');

    await svc.deleteMessage({
      queue_name: 'factory-q',
      receipt_handle: recv.messages[0].receipt_handle,
    });

    const empty = await svc.receiveMessage({ queue_name: 'factory-q' });
    expect(empty.messages).toHaveLength(0);
  });
});

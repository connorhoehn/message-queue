// Phase 4.4 — redrive idempotency-key replay protection.
//
// Covers the contract surfaced in docs/event-catalog-binding.md follow-up:
// a redrive call carrying `idempotency_key` may be safely retried, and
// only runs once per (source_queue, key) within the TTL window. All
// non-key callers see today's behavior unchanged.

import { QueueService } from '../../src/services/QueueService.js';

describe('DLQ redrive — idempotency-key replay protection', () => {
  let queueService: QueueService;
  const sourceQueue = 'redrive-idem-source';
  const targetQueue = 'redrive-idem-target';

  beforeEach(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: sourceQueue,
      configuration: {},
    });
    await queueService.createQueue({
      queue_name: targetQueue,
      configuration: {},
    });
  });

  afterEach(async () => {
    await queueService.deleteQueue({ queue_name: sourceQueue });
    await queueService.deleteQueue({ queue_name: targetQueue });
    delete process.env.REDRIVE_IDEMPOTENCY_TTL_SECONDS;
  });

  async function approxQueueDepth(name: string): Promise<number> {
    const attrs = await queueService.getQueueAttributes({ queue_name: name });
    const pending = parseInt(
      attrs.attributes.ApproximateNumberOfMessages || '0',
      10,
    );
    const inflight = parseInt(
      attrs.attributes.ApproximateNumberOfMessagesNotVisible || '0',
      10,
    );
    return pending + inflight;
  }

  async function seed(queue: string, count: number): Promise<void> {
    for (let i = 0; i < count; i++) {
      await queueService.sendMessage({
        queue_name: queue,
        message_body: `msg-${i}`,
      });
    }
  }

  it('replays the prior audit response when the same key is reused', async () => {
    await seed(sourceQueue, 5);

    const first = await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 5,
      idempotency_key: 'redrive-batch-2026-05-17-A',
    });

    expect(first.messages_redriven).toBe(5);
    expect(first.cached).toBe(false);
    expect(first.audit_id).toBeDefined();
    expect(await approxQueueDepth(sourceQueue)).toBe(0);
    expect(await approxQueueDepth(targetQueue)).toBe(5);

    // Replay with the same key — source is empty now, but a non-idempotent
    // retry would still run (redriving 0) and write a fresh audit row.
    // The cached path returns the original audit_id and redriven count.
    const replay = await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 5,
      idempotency_key: 'redrive-batch-2026-05-17-A',
    });

    expect(replay.cached).toBe(true);
    expect(replay.messages_redriven).toBe(5);
    expect(replay.audit_id).toBe(first.audit_id);
    // Source still drained, target not double-counted.
    expect(await approxQueueDepth(targetQueue)).toBe(5);
  });

  it('does not include cached field when no idempotency_key is supplied', async () => {
    await seed(sourceQueue, 3);

    const resp = await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 3,
    });

    expect(resp.messages_redriven).toBe(3);
    expect(resp.cached).toBeUndefined();
  });

  it('treats different keys against the same source queue as distinct runs', async () => {
    await seed(sourceQueue, 10);

    const a = await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 5,
      idempotency_key: 'batch-A',
    });
    const b = await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 5,
      idempotency_key: 'batch-B',
    });

    expect(a.cached).toBe(false);
    expect(b.cached).toBe(false);
    expect(a.audit_id).not.toBe(b.audit_id);
    expect(a.messages_redriven + b.messages_redriven).toBe(10);
    expect(await approxQueueDepth(targetQueue)).toBe(10);
  });

  it('expires cached entries beyond the configured TTL', async () => {
    await seed(sourceQueue, 4);

    process.env.REDRIVE_IDEMPOTENCY_TTL_SECONDS = '1';
    const first = await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 4,
      idempotency_key: 'expiring-key',
    });
    expect(first.cached).toBe(false);
    expect(first.messages_redriven).toBe(4);

    // Wait past the 1-second TTL.
    await new Promise((resolve) => setTimeout(resolve, 1100));

    // Re-send so there's work to do and confirm the call runs again.
    await seed(sourceQueue, 2);

    const replay = await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 2,
      idempotency_key: 'expiring-key',
    });

    expect(replay.cached).toBe(false);
    expect(replay.messages_redriven).toBe(2);
    expect(replay.audit_id).not.toBe(first.audit_id);
  });

  it('persists idempotency_key on the audit row for operator forensics', async () => {
    await seed(sourceQueue, 1);

    await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 1,
      idempotency_key: 'audit-key-1',
    });

    const audits = await queueService
      .getDlqStore()
      .listAuditRecords(sourceQueue, 10);
    const matched = audits.find((a) => a.idempotencyKey === 'audit-key-1');
    expect(matched).toBeDefined();
    expect(matched?.redrivenCount).toBe(1);
  });
});

// Chaos: storage-failure
//
// Verifies that the QueueService surfaces (rather than swallows) durable
// MessageStore write failures, that DLQ-audit-row write failures are
// non-fatal (the in-memory DLQ still receives the envelope), and that
// the queue is not left in a stuck state once the store recovers.
//
// All tests use in-memory fakes — no real DDB.

import type { Envelope } from 'distributed-core/messaging-queue';
import { QueueService } from '../../src/services/QueueService.js';
import type { MessageStore } from '../../src/storage/MessageStore.js';
import type {
  DlqStore,
  DlqRecord,
  RedriveAuditRecord,
  DlqListOptions,
} from '../../src/storage/DlqStore.js';
import type { QueueConfiguration } from '../../src/types/index.js';

/**
 * MessageStore mock that lets each call decide pass/fail. Bodies are
 * persisted in a Map so we can prove ordering after the failure window
 * closes (no stuck state).
 */
class FlakyMessageStore implements MessageStore {
  /** Set to true to force every write to throw. */
  failWrites = false;
  /** Number of times putMessageBatch was called (success + fail). */
  writeAttempts = 0;
  private readonly configs = new Map<string, QueueConfiguration>();
  private readonly bodies = new Map<string, Map<string, Envelope<unknown>>>();

  async init(): Promise<void> {}
  async shutdown(): Promise<void> {}

  async putQueueConfig(config: QueueConfiguration): Promise<void> {
    this.configs.set(config.queue_name, config);
  }
  async getQueueConfig(queueName: string): Promise<QueueConfiguration | null> {
    return this.configs.get(queueName) ?? null;
  }
  async listQueueNames(): Promise<string[]> {
    return Array.from(this.configs.keys());
  }
  async deleteQueue(queueName: string): Promise<void> {
    this.configs.delete(queueName);
    this.bodies.delete(queueName);
  }
  async putMessage(queueName: string, envelope: Envelope<unknown>): Promise<void> {
    return this.putMessageBatch(queueName, [envelope]);
  }
  async putMessageBatch(
    queueName: string,
    envelopes: ReadonlyArray<Envelope<unknown>>,
  ): Promise<void> {
    this.writeAttempts++;
    if (this.failWrites) {
      throw new Error('FlakyMessageStore: simulated DDB outage on write');
    }
    let bucket = this.bodies.get(queueName);
    if (!bucket) {
      bucket = new Map();
      this.bodies.set(queueName, bucket);
    }
    for (const e of envelopes) bucket.set(e.id, e);
  }
  async deleteMessage(queueName: string, envelopeId: string): Promise<void> {
    this.bodies.get(queueName)?.delete(envelopeId);
  }
  async loadPending(queueName: string): Promise<Envelope<unknown>[]> {
    return Array.from(this.bodies.get(queueName)?.values() ?? []);
  }
  async approximateMessageCount(queueName: string): Promise<number> {
    return this.bodies.get(queueName)?.size ?? 0;
  }
}

/**
 * DlqStore mock whose putDlqRecord throws on demand. Used to prove the
 * DLQ-routing path is resilient to audit-row write failures (the
 * in-memory DeadLetterQueue + the per-queue DLQ callback still fire).
 */
class FailingDlqStore implements DlqStore {
  failPutDlq = false;
  dlqWriteAttempts = 0;
  audit: RedriveAuditRecord[] = [];

  async init(): Promise<void> {}
  async shutdown(): Promise<void> {}
  async putDlqRecord(_record: DlqRecord): Promise<void> {
    this.dlqWriteAttempts++;
    if (this.failPutDlq) {
      throw new Error('FailingDlqStore: simulated audit row write failure');
    }
  }
  async listDlqRecords(_q: string, _opts?: DlqListOptions): Promise<DlqRecord[]> {
    return [];
  }
  async deleteDlqRecord(): Promise<void> {}
  async clearDlqRecords(): Promise<void> {}
  async putAuditRecord(record: RedriveAuditRecord): Promise<void> {
    this.audit.push(record);
  }
  async listAuditRecords(): Promise<RedriveAuditRecord[]> {
    return this.audit;
  }
}

describe('chaos: storage write failure', () => {
  let store: FlakyMessageStore;
  let dlqStore: FailingDlqStore;
  let service: QueueService;

  beforeEach(async () => {
    store = new FlakyMessageStore();
    dlqStore = new FailingDlqStore();
    service = new QueueService({ messageStore: store, dlqStore });
  });

  afterEach(async () => {
    await service.shutdown(500);
  });

  it('surfaces enqueueBatch errors back to QueueService.sendMessage', async () => {
    await service.createQueue({
      queue_name: 'chaos-store-q1',
      configuration: { visibility_timeout_seconds: 5 },
    });

    store.failWrites = true;
    await expect(
      service.sendMessage({
        queue_name: 'chaos-store-q1',
        message_body: 'will-fail',
      }),
    ).rejects.toThrow(/simulated DDB outage/);

    // The error must NOT be silently swallowed and the in-memory queue
    // must not have grown a phantom message.
    const attrs = await service.getQueueAttributes({ queue_name: 'chaos-store-q1' });
    expect(parseInt(attrs.attributes.ApproximateNumberOfMessages ?? '0', 10)).toBe(0);
  });

  it('queue recovers after the failure window closes (no stuck state)', async () => {
    await service.createQueue({
      queue_name: 'chaos-store-q2',
      configuration: { visibility_timeout_seconds: 5 },
    });

    // Phase 1: failure.
    store.failWrites = true;
    await expect(
      service.sendMessage({ queue_name: 'chaos-store-q2', message_body: 'fail-1' }),
    ).rejects.toThrow();
    await expect(
      service.sendMessage({ queue_name: 'chaos-store-q2', message_body: 'fail-2' }),
    ).rejects.toThrow();

    // Phase 2: storage recovers; sends now succeed and are delivered.
    store.failWrites = false;
    const resp1 = await service.sendMessage({
      queue_name: 'chaos-store-q2',
      message_body: 'ok-1',
    });
    const resp2 = await service.sendMessage({
      queue_name: 'chaos-store-q2',
      message_body: 'ok-2',
    });
    expect(resp1.message_id).toBeTruthy();
    expect(resp2.message_id).toBeTruthy();

    const received = await service.receiveMessage({
      queue_name: 'chaos-store-q2',
      max_number_of_messages: 10,
    });
    const bodies = received.messages.map((m) => m.body).sort();
    expect(bodies).toEqual(['ok-1', 'ok-2']);
  });

  it('DLQ-audit-row write failure does not block DLQ routing', async () => {
    // Set up a main queue with a DLQ + redrive policy, and force the
    // DlqStore.putDlqRecord call (the structured audit row) to throw.
    await service.createQueue({
      queue_name: 'chaos-dlq-tgt',
      configuration: {},
    });
    await service.createQueue({
      queue_name: 'chaos-main',
      configuration: {
        visibility_timeout_seconds: 1,
        redrive_policy: {
          dead_letter_target_arn: 'arn:message-queue:queue:chaos-dlq-tgt',
          max_receive_count: 1,
        },
      },
    });

    // Send one message into main, then receive it twice past the
    // max_receive_count threshold so it routes to the DLQ. The DlqStore
    // audit write will throw on every call — the in-memory DLQ-callback
    // path must still deliver the envelope.
    dlqStore.failPutDlq = true;

    await service.sendMessage({
      queue_name: 'chaos-main',
      message_body: 'dlq-bound',
    });

    // First receive — visibility timeout 1s.
    const r1 = await service.receiveMessage({
      queue_name: 'chaos-main',
      max_number_of_messages: 1,
      visibility_timeout: 1,
    });
    expect(r1.messages).toHaveLength(1);
    expect(r1.messages[0].approximate_receive_count).toBe(1);

    // Let the visibility expire and re-receive — this push exceeds
    // max_receive_count (1) on the second-attempt path and triggers DLQ.
    await new Promise((r) => setTimeout(r, 1100));
    await service.receiveMessage({
      queue_name: 'chaos-main',
      max_number_of_messages: 1,
      visibility_timeout: 1,
    });
    await new Promise((r) => setTimeout(r, 1100));
    await service.receiveMessage({
      queue_name: 'chaos-main',
      max_number_of_messages: 1,
      visibility_timeout: 1,
    });

    // The audit row write failed (we tried), but the DLQ queue itself
    // received the envelope.
    expect(dlqStore.dlqWriteAttempts).toBeGreaterThanOrEqual(1);
    const dlq = await service.receiveMessage({
      queue_name: 'chaos-dlq-tgt',
      max_number_of_messages: 1,
    });
    expect(dlq.messages).toHaveLength(1);
    expect(dlq.messages[0].body).toBe('dlq-bound');

    // And after audit recovers, subsequent sends still succeed: no stuck state.
    dlqStore.failPutDlq = false;
    const ok = await service.sendMessage({
      queue_name: 'chaos-main',
      message_body: 'post-recovery',
    });
    expect(ok.message_id).toBeTruthy();
  });
});

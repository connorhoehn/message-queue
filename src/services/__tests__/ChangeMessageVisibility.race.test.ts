// REC-15: extending visibility must keep the caller's own message. The old
// implementation nacked the message and re-leased the front of the queue;
// while the durable lease release was awaited, a second consumer could take
// the nacked message, and the extending consumer got someone else's job,
// which it later deleted.
import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import { InMemoryLeaseStore } from '../../storage/InMemoryLeaseStore.js';
import { DurableBackedBatchedQueue } from '../../storage/DurableBackedBatchedQueue.js';
import { InMemoryMessageStore } from '../../storage/InMemoryMessageStore.js';
import type { QueueConfiguration, InternalMessage } from '../../types/index.js';

/** Lease store whose release() waits until the test lets it go. */
class GatedLeaseStore extends InMemoryLeaseStore {
  gate: Promise<void> | null = null;
  open: (() => void) | null = null;
  hold(): void {
    this.gate = new Promise((resolve) => { this.open = resolve; });
  }
  override async release(queueName: string, receiptHandle: string, owner: string): Promise<boolean> {
    if (this.gate) await this.gate;
    return super.release(queueName, receiptHandle, owner);
  }
}

const config = (): QueueConfiguration => ({
  queue_name: 'race',
  visibility_timeout_seconds: 30,
  message_retention_period_seconds: 345600,
  max_message_size_bytes: 262144,
  max_inflight_messages: 120000,
  receive_wait_time_seconds: 0,
  delay_seconds: 0,
  fifo_queue: false,
  content_based_deduplication: false,
});

describe('changeMessageVisibility with two consumers (REC-15)', () => {
  let queue: QueueInstance;
  let leases: GatedLeaseStore;

  beforeEach(() => {
    leases = new GatedLeaseStore();
    queue = new QueueInstance(config(), new InMemoryBatchedQueue(), null, leases);
  });

  afterEach(async () => {
    leases.open?.();
    await queue.shutdown();
  });

  async function receiveOne() {
    const r = await queue.receiveMessage({ queue_name: 'race', max_number_of_messages: 1 });
    return r.messages[0];
  }

  it('a heartbeat racing another receive keeps its own job, and the other consumer gets the next one', async () => {
    await queue.sendMessage({ queue_name: 'race', message_body: 'job-A' });
    await queue.sendMessage({ queue_name: 'race', message_body: 'job-B' });

    const a = await receiveOne();
    expect(a.body).toBe('job-A');

    // Worker 1 heartbeats; while that call is suspended on the lease store,
    // worker 2 receives.
    leases.hold();
    const extending = queue.changeMessageVisibility({ receipt_handle: a.receipt_handle, visibility_timeout: 60 });
    await new Promise((r) => setImmediate(r));
    const b = await receiveOne();
    leases.open!();
    const extended = await extending;

    expect(b.body).toBe('job-B');
    expect(extended.new_receipt_handle).toBeDefined();

    // Worker 1 finishes and deletes with its new handle: that must remove
    // job-A, not job-B.
    await queue.deleteMessage({ receipt_handle: extended.new_receipt_handle! });
    await queue.deleteMessage({ receipt_handle: b.receipt_handle });

    const left = await queue.receiveMessage({ queue_name: 'race', max_number_of_messages: 10 });
    expect(left.messages).toHaveLength(0);
  });

  it('an extended message is not handed to another consumer', async () => {
    await queue.sendMessage({ queue_name: 'race', message_body: 'only-job' });
    const a = await receiveOne();
    const extended = await queue.changeMessageVisibility({ receipt_handle: a.receipt_handle, visibility_timeout: 60 });
    expect(extended.new_receipt_handle).toBeDefined();
    expect(await receiveOne()).toBeUndefined();
  });

  it('the old handle stops working after an extension', async () => {
    await queue.sendMessage({ queue_name: 'race', message_body: 'job' });
    const a = await receiveOne();
    await queue.changeMessageVisibility({ receipt_handle: a.receipt_handle, visibility_timeout: 60 });
    await expect(queue.deleteMessage({ receipt_handle: a.receipt_handle })).rejects.toThrow();
  });

  it('a handle whose lease was swept and re-leased cannot delete the new holder\'s message', async () => {
    await queue.sendMessage({ queue_name: 'race', message_body: 'job' });
    const a = await queue.receiveMessage({ queue_name: 'race', max_number_of_messages: 1, visibility_timeout: 1 });
    // Expire worker 1's lease in the queue and recover it, then let worker 2 take it.
    const bq = (queue as unknown as { batchedQueue: { inflight: Map<string, { leaseExpiresAtMs: number }> } }).batchedQueue;
    for (const lease of bq.inflight.values()) lease.leaseExpiresAtMs = 0;
    (queue as unknown as { recoverExpiredLeases(): void }).recoverExpiredLeases();
    const b = await receiveOne();
    expect(b.body).toBe('job');

    // Worker 1's in-memory entry may still look unexpired; it must still be refused.
    const entries = (queue as unknown as { receiptHandles: Map<string, { expiresAtMs: number }> }).receiptHandles;
    const stale = entries.get(a.messages[0].receipt_handle);
    expect(stale).toBeDefined();
    stale!.expiresAtMs = Date.now() + 60_000;
    await expect(queue.deleteMessage({ receipt_handle: a.messages[0].receipt_handle }))
      .rejects.toThrow('Receipt handle is no longer active for this message');
    // The refusal dropped the stale entry, so the handle is unknown now.
    await expect(queue.changeMessageVisibility({ receipt_handle: a.messages[0].receipt_handle, visibility_timeout: 30 }))
      .rejects.toThrow(/Invalid receipt handle|no longer active/);

    // Worker 2 still owns and can delete it.
    await queue.deleteMessage({ receipt_handle: b.receipt_handle });
  });

  it('visibility 0 returns the message to the queue at once', async () => {
    await queue.sendMessage({ queue_name: 'race', message_body: 'job' });
    const a = await receiveOne();
    const res = await queue.changeMessageVisibility({ receipt_handle: a.receipt_handle, visibility_timeout: 0 });
    expect(res.new_receipt_handle).toBeUndefined();
    const again = await receiveOne();
    expect(again.body).toBe('job');
    await expect(queue.deleteMessage({ receipt_handle: a.receipt_handle })).rejects.toThrow();
  });
});

// Durable backend: when the lease-store release fails during an extension or
// a visibility-0 hand-back, the old handle's durable record stays live. The
// cross-process delete path used to accept it and delete the message once it
// was pending again.
describe('an old handle whose durable release failed (durable backend)', () => {
  class FailingLeaseStore extends InMemoryLeaseStore {
    failRelease = false;
    override async release(queueName: string, receiptHandle: string, owner: string): Promise<boolean> {
      if (this.failRelease) throw new Error('lease store down');
      return super.release(queueName, receiptHandle, owner);
    }
  }
  type Priv = {
    batchedQueue: { inflight: Map<string, { leaseExpiresAtMs: number }>; pending: unknown[] };
    recoverExpiredLeases(): void;
  };
  let queue: QueueInstance;
  let leases: FailingLeaseStore;

  beforeEach(() => {
    leases = new FailingLeaseStore();
    queue = new QueueInstance(config(),
      new DurableBackedBatchedQueue<InternalMessage>({ store: new InMemoryMessageStore(), queueName: 'race' }),
      null, leases);
  });
  afterEach(async () => { await queue.shutdown(); });

  const receive = async (vt?: number) => (await queue.receiveMessage({
    queue_name: 'race', max_number_of_messages: 1, ...(vt !== undefined ? { visibility_timeout: vt } : {}),
  })).messages[0];

  it('after a failed release on extension, the old handle cannot delete the message once it is pending again', async () => {
    await queue.sendMessage({ queue_name: 'race', message_body: 'job' });
    const a = await receive(30);
    leases.failRelease = true;
    const ext = await queue.changeMessageVisibility({ receipt_handle: a.receipt_handle, visibility_timeout: 1 });
    leases.failRelease = false;
    expect(ext.new_receipt_handle).toBeDefined();
    // The extended lease lapses and the message goes back to pending.
    const p = queue as unknown as Priv;
    for (const l of p.batchedQueue.inflight.values()) l.leaseExpiresAtMs = 0;
    p.recoverExpiredLeases();
    await expect(queue.deleteMessage({ receipt_handle: a.receipt_handle }))
      .rejects.toThrow('Receipt handle is no longer active for this message');
    // The refusal also released the leftover durable record, so the handle is now unknown.
    await expect(queue.changeMessageVisibility({ receipt_handle: a.receipt_handle, visibility_timeout: 30 }))
      .rejects.toThrow('Invalid receipt handle');
    const again = await receive();
    expect(again?.body).toBe('job');
  });

  it('after a failed release on visibility 0, the old handle cannot delete the pending message', async () => {
    await queue.sendMessage({ queue_name: 'race', message_body: 'job' });
    const a = await receive(30);
    leases.failRelease = true;
    await queue.changeMessageVisibility({ receipt_handle: a.receipt_handle, visibility_timeout: 0 });
    leases.failRelease = false;
    await expect(queue.deleteMessage({ receipt_handle: a.receipt_handle }))
      .rejects.toThrow('Receipt handle is no longer active for this message');
    const again = await receive();
    expect(again?.body).toBe('job');
  });
});


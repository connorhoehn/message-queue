// Chaos: shutdown-mid-send
//
// Verifies that QueueService.shutdown() during an in-flight send either
// allows the send to complete cleanly or surfaces a "shutting down"
// error — never leaving partially-written state — and that subsequent
// sends after shutdown fail fast.

import type { Envelope } from 'distributed-core/messaging-queue';
import { QueueService } from '../../src/services/QueueService.js';
import type { MessageStore } from '../../src/storage/MessageStore.js';
import type { QueueConfiguration } from '../../src/types/index.js';

/**
 * MessageStore whose putMessageBatch can be held open with an
 * externally resolvable promise, letting tests interleave shutdown()
 * with an in-flight enqueue.
 */
class GatedMessageStore implements MessageStore {
  private readonly configs = new Map<string, QueueConfiguration>();
  private readonly bodies = new Map<string, Map<string, Envelope<unknown>>>();
  private gate: Promise<void> | null = null;
  private gateResolve: (() => void) | null = null;
  inFlightWrites = 0;

  /** Pause every subsequent putMessageBatch until releaseGate() is called. */
  openGate(): void {
    this.gate = new Promise((resolve) => {
      this.gateResolve = resolve;
    });
  }
  releaseGate(): void {
    const r = this.gateResolve;
    this.gate = null;
    this.gateResolve = null;
    if (r) r();
  }

  async init(): Promise<void> {}
  async shutdown(): Promise<void> {}
  async putQueueConfig(c: QueueConfiguration): Promise<void> {
    this.configs.set(c.queue_name, c);
  }
  async getQueueConfig(name: string): Promise<QueueConfiguration | null> {
    return this.configs.get(name) ?? null;
  }
  async listQueueNames(): Promise<string[]> {
    return Array.from(this.configs.keys());
  }
  async deleteQueue(name: string): Promise<void> {
    this.configs.delete(name);
    this.bodies.delete(name);
  }
  async putMessage(name: string, env: Envelope<unknown>): Promise<void> {
    return this.putMessageBatch(name, [env]);
  }
  async putMessageBatch(
    name: string,
    envs: ReadonlyArray<Envelope<unknown>>,
  ): Promise<void> {
    this.inFlightWrites++;
    try {
      if (this.gate) {
        await this.gate;
      }
      let bucket = this.bodies.get(name);
      if (!bucket) {
        bucket = new Map();
        this.bodies.set(name, bucket);
      }
      for (const e of envs) bucket.set(e.id, e);
    } finally {
      this.inFlightWrites--;
    }
  }
  async deleteMessage(name: string, id: string): Promise<void> {
    this.bodies.get(name)?.delete(id);
  }
  async loadPending(name: string): Promise<Envelope<unknown>[]> {
    return Array.from(this.bodies.get(name)?.values() ?? []);
  }
  async approximateMessageCount(name: string): Promise<number> {
    return this.bodies.get(name)?.size ?? 0;
  }
  /** Test helper — visible to assertions. */
  countPersisted(name: string): number {
    return this.bodies.get(name)?.size ?? 0;
  }
}

describe('chaos: shutdown mid-send', () => {
  let store: GatedMessageStore;
  let service: QueueService;
  const queueName = 'chaos-shutdown-q';

  beforeEach(async () => {
    store = new GatedMessageStore();
    service = new QueueService({ messageStore: store });
    await service.createQueue({
      queue_name: queueName,
      configuration: { visibility_timeout_seconds: 5 },
    });
  });

  it('in-flight send either completes cleanly or surfaces shutdown error', async () => {
    // Hold the durable write open.
    store.openGate();

    // Kick off a send that is parked inside putMessageBatch.
    const sendP = service.sendMessage({
      queue_name: queueName,
      message_body: 'in-flight',
    });

    // Yield so the send actually reaches the gate.
    await new Promise((r) => setImmediate(r));
    expect(store.inFlightWrites).toBe(1);

    // Begin shutdown while the send is parked. Shutdown calls
    // QueueInstance.shutdown() which sets isShuttingDown and resolves
    // its sweeper/intervals; it does not abort the in-flight enqueue.
    const shutdownP = service.shutdown(2000);
    // Give shutdown a chance to flip the flag.
    await new Promise((r) => setImmediate(r));

    // Now release the durable write. The send either:
    //   (a) completes successfully — the in-memory enqueue then fires
    //       (the enqueue is still on the BatchedQueue's in-memory side
    //       which is unaware of shutdown), OR
    //   (b) throws because the QueueInstance flipped isShuttingDown
    //       between its initial gate check and a later branch.
    store.releaseGate();

    let outcome: 'ok' | 'err' = 'ok';
    let err: unknown;
    try {
      await sendP;
    } catch (e) {
      outcome = 'err';
      err = e;
    }
    await shutdownP;

    if (outcome === 'err') {
      // The error must be the shutdown one — never a partial-write
      // surprise.
      expect(String(err)).toMatch(/shutting down|shutdown/i);
    } else {
      // Or it completed; in that case the message is durably present.
      expect(store.countPersisted(queueName)).toBe(1);
    }

    // Importantly: in-flight counter is back to zero (no half-finished
    // writes leaking).
    expect(store.inFlightWrites).toBe(0);
  });

  it('subsequent sendMessage calls after shutdown fail fast', async () => {
    await service.shutdown(500);

    await expect(
      service.sendMessage({
        queue_name: queueName,
        message_body: 'post-shutdown',
      }),
    ).rejects.toThrow(/shutting down/i);
  });

  it('shutdown does not leave partial state in the durable store', async () => {
    // Send a few messages cleanly first.
    await service.sendMessage({ queue_name: queueName, message_body: 'one' });
    await service.sendMessage({ queue_name: queueName, message_body: 'two' });
    expect(store.countPersisted(queueName)).toBe(2);

    // Now park a write, shutdown, and release.
    store.openGate();
    const parked = service.sendMessage({
      queue_name: queueName,
      message_body: 'three',
    });
    await new Promise((r) => setImmediate(r));

    const shutdownP = service.shutdown(2000);
    await new Promise((r) => setImmediate(r));
    store.releaseGate();

    // Drain.
    await parked.catch(() => undefined);
    await shutdownP;

    // The durable store should reflect either 2 (parked send rejected
    // before persistence) or 3 (parked send completed durably). Never
    // a half-state like a partial envelope.
    const count = store.countPersisted(queueName);
    expect([2, 3]).toContain(count);
    expect(store.inFlightWrites).toBe(0);
  });
});

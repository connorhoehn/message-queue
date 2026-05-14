// InMemoryLeaseStore — default LeaseStore that mirrors today's behavior.
//
// Backwards-compat: when MESSAGE_QUEUE_STORE is unset or "memory" the
// QueueService wires this in. It satisfies the LeaseStore contract over a
// process-local Map so existing tests + single-process production behavior
// stays identical.
//
// Note: the QueueInstance already tracks lease state in its own
// `receiptHandles` Map (it has to, for non-durable behavior). This
// InMemoryLeaseStore is therefore *redundant* with that map but exists so
// the QueueInstance code path is unconditional w.r.t. durability — no
// `if (durable)` branches in the hot path. Both maps stay in sync via
// QueueInstance's own calls.

import type { LeaseRecord, LeaseStore } from './LeaseStore.js';

interface Entry {
  record: LeaseRecord;
}

export class InMemoryLeaseStore implements LeaseStore {
  private readonly byQueue = new Map<string, Map<string, Entry>>();

  async init(): Promise<void> {
    // no-op
  }

  async shutdown(): Promise<void> {
    this.byQueue.clear();
  }

  private bucket(queueName: string): Map<string, Entry> {
    let b = this.byQueue.get(queueName);
    if (!b) {
      b = new Map();
      this.byQueue.set(queueName, b);
    }
    return b;
  }

  async tryClaim(queueName: string, record: LeaseRecord): Promise<boolean> {
    const b = this.bucket(queueName);
    const existing = b.get(record.receiptHandle);
    if (existing && existing.record.claimedUntilMs > Date.now()) {
      return false;
    }
    b.set(record.receiptHandle, { record });
    return true;
  }

  async release(queueName: string, receiptHandle: string, owner: string): Promise<boolean> {
    const b = this.byQueue.get(queueName);
    if (!b) return false;
    const entry = b.get(receiptHandle);
    if (!entry || entry.record.claimedBy !== owner) return false;
    b.delete(receiptHandle);
    return true;
  }

  async extend(
    queueName: string,
    receiptHandle: string,
    owner: string,
    newClaimedUntilMs: number,
  ): Promise<number | null> {
    const b = this.byQueue.get(queueName);
    if (!b) return null;
    const entry = b.get(receiptHandle);
    if (!entry) return null;
    if (entry.record.claimedBy !== owner) return null;
    if (entry.record.claimedUntilMs <= Date.now()) return null;
    const updated: LeaseRecord = {
      ...entry.record,
      claimedUntilMs: newClaimedUntilMs,
    };
    b.set(receiptHandle, { record: updated });
    return newClaimedUntilMs;
  }

  async get(queueName: string, receiptHandle: string): Promise<LeaseRecord | null> {
    return this.byQueue.get(queueName)?.get(receiptHandle)?.record ?? null;
  }

  async reapExpired(queueName: string, nowMs: number): Promise<LeaseRecord[]> {
    const b = this.byQueue.get(queueName);
    if (!b) return [];
    const reaped: LeaseRecord[] = [];
    for (const [handle, entry] of b) {
      if (entry.record.claimedUntilMs <= nowMs) {
        reaped.push(entry.record);
        b.delete(handle);
      }
    }
    return reaped;
  }

  async clearQueue(queueName: string): Promise<void> {
    this.byQueue.delete(queueName);
  }
}

// InMemoryConsumerOffsetStore — default ConsumerOffsetStore that mirrors
// distributed-core's InMemoryOffsetStore behavior (process-local; no
// durability). Identical semantics to pre-Phase-6.
//
// Used when MESSAGE_QUEUE_STORE is unset or "memory" so existing tests +
// in-process dev flows keep their semantics.

import type {
  ConsumerOffsetRecord,
  ConsumerOffsetStore,
} from './ConsumerOffsetStore.js';

export class InMemoryConsumerOffsetStore implements ConsumerOffsetStore {
  private readonly byGroup = new Map<string, Map<string, ConsumerOffsetRecord>>();

  async init(): Promise<void> {
    // no-op
  }

  async shutdown(): Promise<void> {
    this.byGroup.clear();
  }

  private bucket(groupId: string): Map<string, ConsumerOffsetRecord> {
    let b = this.byGroup.get(groupId);
    if (!b) {
      b = new Map();
      this.byGroup.set(groupId, b);
    }
    return b;
  }

  async commit(groupId: string, partition: string, offset: number): Promise<void> {
    const record: ConsumerOffsetRecord = {
      groupId,
      partition,
      offset,
      committedAtMs: Date.now(),
    };
    this.bucket(groupId).set(partition, record);
  }

  async fetch(
    groupId: string,
    partition: string,
  ): Promise<ConsumerOffsetRecord | null> {
    return this.byGroup.get(groupId)?.get(partition) ?? null;
  }

  async listPartitionsForGroup(groupId: string): Promise<string[]> {
    const b = this.byGroup.get(groupId);
    if (!b) return [];
    return Array.from(b.keys());
  }

  async clearGroup(groupId: string): Promise<void> {
    this.byGroup.delete(groupId);
  }

  async listGroups(): Promise<ReadonlyArray<string>> {
    return Array.from(this.byGroup.keys());
  }
}

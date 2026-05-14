// InMemoryQueueMetadataStore — default QueueMetadataStore that mirrors
// today's behavior (process-local; no durability). Identical semantics to
// pre-Phase-6.
//
// Backwards-compat: when MESSAGE_QUEUE_STORE is unset or "memory" the
// QueueStorageFactory wires this in.

import type { QueueConfiguration } from '../types/index.js';
import type {
  QueueMetadataRecord,
  QueueMetadataStore,
} from './QueueMetadataStore.js';

export class InMemoryQueueMetadataStore implements QueueMetadataStore {
  private readonly byName = new Map<string, QueueMetadataRecord>();

  async init(): Promise<void> {
    // no-op
  }

  async shutdown(): Promise<void> {
    this.byName.clear();
  }

  async put(config: QueueConfiguration): Promise<void> {
    const now = Date.now();
    const existing = this.byName.get(config.queue_name);
    const record: QueueMetadataRecord = {
      queueName: config.queue_name,
      config: { ...config },
      createdAtMs: existing?.createdAtMs ?? now,
      updatedAtMs: now,
    };
    this.byName.set(config.queue_name, record);
  }

  async get(queueName: string): Promise<QueueMetadataRecord | null> {
    return this.byName.get(queueName) ?? null;
  }

  async listQueueNames(): Promise<string[]> {
    return Array.from(this.byName.keys());
  }

  async list(): Promise<QueueMetadataRecord[]> {
    return Array.from(this.byName.values());
  }

  async delete(queueName: string): Promise<void> {
    this.byName.delete(queueName);
  }
}

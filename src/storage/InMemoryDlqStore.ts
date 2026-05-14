// InMemoryDlqStore — default DlqStore that adds zero overhead.
//
// Mirrors the InMemoryLeaseStore + InMemoryMessageStore stance: durable
// observability state lives only in this process; identical semantics to
// pre-Phase-3 behavior. When `MESSAGE_QUEUE_STORE=memory` (default) the
// DLQ rows + audit log are still kept in memory so redrive's min-age
// filter + audit endpoints work in single-process dev. They just don't
// survive a restart.

import type {
  DlqListOptions,
  DlqRecord,
  DlqStore,
  RedriveAuditRecord,
} from './DlqStore.js';

export class InMemoryDlqStore implements DlqStore {
  /** queueName -> messageId -> record. */
  private readonly dlqByQueue = new Map<string, Map<string, DlqRecord>>();
  /** sourceQueue -> records (newest last). */
  private readonly auditBySource = new Map<string, RedriveAuditRecord[]>();

  async init(): Promise<void> {
    // no-op
  }

  async shutdown(): Promise<void> {
    this.dlqByQueue.clear();
    this.auditBySource.clear();
  }

  async putDlqRecord(record: DlqRecord): Promise<void> {
    let b = this.dlqByQueue.get(record.queueName);
    if (!b) {
      b = new Map();
      this.dlqByQueue.set(record.queueName, b);
    }
    b.set(record.messageId, record);
  }

  async listDlqRecords(
    queueName: string,
    opts: DlqListOptions = {},
  ): Promise<DlqRecord[]> {
    const b = this.dlqByQueue.get(queueName);
    if (!b) return [];
    const cutoffMs = (opts.minAgeSeconds ?? 0) * 1000;
    const limit = opts.limit ?? 100;
    const nowMs = Date.now();
    const out: DlqRecord[] = [];
    for (const record of b.values()) {
      if (cutoffMs > 0 && nowMs - record.deadAtMs < cutoffMs) continue;
      out.push(record);
    }
    out.sort((a, b) => b.deadAtMs - a.deadAtMs); // newest-first
    return out.slice(0, limit);
  }

  async deleteDlqRecord(
    queueName: string,
    messageId: string,
    _deadAtMs: number,
  ): Promise<void> {
    const b = this.dlqByQueue.get(queueName);
    if (!b) return;
    b.delete(messageId);
  }

  async clearDlqRecords(queueName: string): Promise<void> {
    this.dlqByQueue.delete(queueName);
  }

  async putAuditRecord(record: RedriveAuditRecord): Promise<void> {
    let arr = this.auditBySource.get(record.sourceQueue);
    if (!arr) {
      arr = [];
      this.auditBySource.set(record.sourceQueue, arr);
    }
    arr.push(record);
  }

  async listAuditRecords(
    sourceQueue: string,
    limit: number = 100,
  ): Promise<RedriveAuditRecord[]> {
    const arr = this.auditBySource.get(sourceQueue) ?? [];
    // Newest-first.
    return [...arr].sort((a, b) => b.auditAtMs - a.auditAtMs).slice(0, limit);
  }
}

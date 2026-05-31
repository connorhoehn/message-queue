/**
 * Owns FIFO group locks and the receive-scan mutex for a single queue.
 *
 * Extracted from QueueInstance (hub#1247) so "stuck FIFO group" incidents
 * start from a tight surface area instead of grepping through unrelated
 * send/receive/visibility/delete code paths.
 *
 * Invariants:
 *  - `acquire(groupId)` is called once per receive scan that picks a
 *    message from `groupId`. `release(groupId)` is called when the
 *    matching delete or lease-expiry recovery completes. SQS FIFO
 *    semantics require at most one in-flight message per group, so the
 *    receive scan checks `isLocked(groupId)` before leasing.
 *  - `withReceiveMutex(fn)` serializes concurrent FIFO receive scans so
 *    nack-unshift interleaving cannot corrupt per-group ordering.
 *  - `audit(inflight)` sweeps orphaned locks — entries whose group has
 *    no in-flight lease. Run from the background sweep or manually by
 *    an operator to unblock stuck groups.
 */

export interface InflightLeaseEntry {
  envelope: { groupId?: string };
}

export class FifoGroupLockManager {
  private readonly locks = new Map<string, boolean>(); // groupId -> locked
  private receiveMutex: Promise<void> = Promise.resolve();

  acquire(groupId: string): void {
    this.locks.set(groupId, true);
  }

  release(groupId: string): void {
    this.locks.delete(groupId);
  }

  isLocked(groupId: string): boolean {
    return this.locks.has(groupId);
  }

  snapshotLocked(): Set<string> {
    return new Set(this.locks.keys());
  }

  size(): number {
    return this.locks.size;
  }

  async withReceiveMutex<T>(fn: () => Promise<T>): Promise<T> {
    let release!: () => void;
    const prev = this.receiveMutex;
    this.receiveMutex = new Promise<void>((r) => {
      release = r;
    });
    await prev;
    try {
      return await fn();
    } finally {
      release();
    }
  }

  /**
   * Sweep orphaned locks. If `inflight` is undefined, clear everything
   * (defensive: some backing queues may not expose their inflight map).
   * Returns the number of locks cleared.
   */
  audit(inflight: Map<unknown, InflightLeaseEntry> | undefined): number {
    if (!inflight) {
      const cleared = this.locks.size;
      this.locks.clear();
      return cleared;
    }
    let cleared = 0;
    for (const [groupId] of this.locks) {
      let hasInflight = false;
      for (const [, lease] of inflight) {
        if (lease.envelope.groupId === groupId) {
          hasInflight = true;
          break;
        }
      }
      if (!hasInflight) {
        this.locks.delete(groupId);
        cleared++;
      }
    }
    return cleared;
  }
}

import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';

describe('QueueInstance.auditFifoGroupLocks', () => {
  let queue: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  let config: QueueConfiguration;

  beforeEach(() => {
    config = {
      queue_name: 'audit-fifo-locks',
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      max_inflight_messages: 120000,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      fifo_queue: true,
      content_based_deduplication: true,
    };
    batchedQueue = new InMemoryBatchedQueue();
    queue = new QueueInstance(config, batchedQueue);
  });

  afterEach(async () => {
    await queue.shutdown();
  });

  it('clears all locks via the !inflight fallback when the backing queue lacks an inflight map', () => {
    const q = queue as any;
    // Swap to a stub batchedQueue with no `inflight` field — exercises the
    // defensive early-return path (lines 1600-1603 in QueueInstance.ts).
    // recoverExpiredLeases also guards against !inflight, so the periodic
    // sweep stays a no-op for the rest of this test.
    q.batchedQueue = {};
    q.fifoGroupLocks.set('group-a', true);
    q.fifoGroupLocks.set('group-b', true);
    q.fifoGroupLocks.set('group-c', true);

    expect(queue.auditFifoGroupLocks()).toBe(3);
    expect(q.fifoGroupLocks.size).toBe(0);
  });

  it('returns 0 via the !inflight fallback when there are no locks to clear', () => {
    const q = queue as any;
    q.batchedQueue = {};

    expect(queue.auditFifoGroupLocks()).toBe(0);
  });

  it('clears orphaned locks that have no matching in-flight lease', () => {
    const q = queue as any;
    // inflight is the real Map but empty (no messages received). A stale
    // lock entry should be swept by the !hasInflight branch.
    q.fifoGroupLocks.set('orphaned-group', true);

    expect(queue.auditFifoGroupLocks()).toBe(1);
    expect(q.fifoGroupLocks.has('orphaned-group')).toBe(false);
  });

  it('retains locks when a matching in-flight lease exists, and clears only orphans alongside', async () => {
    // Send + receive a FIFO message to set up a real lease + lock for live-group.
    await queue.sendMessage({
      queue_name: 'audit-fifo-locks',
      message_body: 'live',
      message_group_id: 'live-group',
    });
    const received = await queue.receiveMessage({
      queue_name: 'audit-fifo-locks',
      max_number_of_messages: 1,
    });
    expect(received.messages).toHaveLength(1);

    const q = queue as any;
    expect(q.fifoGroupLocks.has('live-group')).toBe(true);

    // Seed an orphaned lock alongside the live one.
    q.fifoGroupLocks.set('orphaned-group', true);

    expect(queue.auditFifoGroupLocks()).toBe(1);
    expect(q.fifoGroupLocks.has('live-group')).toBe(true);
    expect(q.fifoGroupLocks.has('orphaned-group')).toBe(false);
  });
});

import { FifoGroupLockManager } from '../FifoGroupLockManager.js';

describe('FifoGroupLockManager', () => {
  describe('acquire / release / isLocked / size', () => {
    it('tracks acquired group ids and reports size', () => {
      const m = new FifoGroupLockManager();
      expect(m.size()).toBe(0);
      m.acquire('g1');
      m.acquire('g2');
      expect(m.size()).toBe(2);
      expect(m.isLocked('g1')).toBe(true);
      expect(m.isLocked('g2')).toBe(true);
      expect(m.isLocked('g3')).toBe(false);
    });

    it('release removes a lock; double-release is a no-op', () => {
      const m = new FifoGroupLockManager();
      m.acquire('g1');
      m.release('g1');
      expect(m.isLocked('g1')).toBe(false);
      expect(m.size()).toBe(0);
      // Double release does not throw or underflow.
      m.release('g1');
      expect(m.size()).toBe(0);
    });

    it('double-acquire is idempotent (set semantics)', () => {
      const m = new FifoGroupLockManager();
      m.acquire('g1');
      m.acquire('g1');
      expect(m.size()).toBe(1);
      m.release('g1');
      expect(m.isLocked('g1')).toBe(false);
    });
  });

  describe('snapshotLocked', () => {
    it('returns a defensive copy that does not mutate the underlying set', () => {
      const m = new FifoGroupLockManager();
      m.acquire('g1');
      m.acquire('g2');
      const snap = m.snapshotLocked();
      expect(snap.has('g1')).toBe(true);
      expect(snap.has('g2')).toBe(true);
      snap.delete('g1');
      // Original is untouched.
      expect(m.isLocked('g1')).toBe(true);
    });
  });

  describe('withReceiveMutex', () => {
    it('serializes concurrent callers so they observe their work in order', async () => {
      const m = new FifoGroupLockManager();
      const order: string[] = [];
      const a = m.withReceiveMutex(async () => {
        order.push('a-start');
        await new Promise((r) => setTimeout(r, 10));
        order.push('a-end');
        return 'a';
      });
      const b = m.withReceiveMutex(async () => {
        order.push('b-start');
        await new Promise((r) => setTimeout(r, 5));
        order.push('b-end');
        return 'b';
      });
      const [ra, rb] = await Promise.all([a, b]);
      expect(ra).toBe('a');
      expect(rb).toBe('b');
      // b cannot start until a has finished.
      expect(order).toEqual(['a-start', 'a-end', 'b-start', 'b-end']);
    });

    it('releases the mutex even when fn throws', async () => {
      const m = new FifoGroupLockManager();
      await expect(
        m.withReceiveMutex(async () => {
          throw new Error('boom');
        }),
      ).rejects.toThrow('boom');
      // Next caller can still acquire.
      const result = await m.withReceiveMutex(async () => 'ok');
      expect(result).toBe('ok');
    });
  });

  describe('audit', () => {
    it('clears all locks via the !inflight fallback when inflight is undefined', () => {
      const m = new FifoGroupLockManager();
      m.acquire('g1');
      m.acquire('g2');
      expect(m.audit(undefined)).toBe(2);
      expect(m.size()).toBe(0);
    });

    it('returns 0 via the !inflight fallback when there are no locks to clear', () => {
      const m = new FifoGroupLockManager();
      expect(m.audit(undefined)).toBe(0);
    });

    it('clears orphans whose groupId has no matching in-flight lease', () => {
      const m = new FifoGroupLockManager();
      m.acquire('live');
      m.acquire('orphan');
      const inflight = new Map<string, { envelope: { groupId?: string } }>([
        ['msg-1', { envelope: { groupId: 'live' } }],
      ]);
      expect(m.audit(inflight)).toBe(1);
      expect(m.isLocked('live')).toBe(true);
      expect(m.isLocked('orphan')).toBe(false);
    });

    it('retains locks whose groupId matches at least one in-flight lease', () => {
      const m = new FifoGroupLockManager();
      m.acquire('g1');
      const inflight = new Map<string, { envelope: { groupId?: string } }>([
        ['msg-a', { envelope: { groupId: 'g1' } }],
        ['msg-b', { envelope: { groupId: 'other' } }],
      ]);
      expect(m.audit(inflight)).toBe(0);
      expect(m.isLocked('g1')).toBe(true);
    });
  });
});

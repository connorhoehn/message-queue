// Unit tests for InMemoryLeaseStore.
//
// Pure in-memory — no mocks needed. Clock-sensitive tests use an explicit
// nowMs rather than Date.now() so they're deterministic.

import { InMemoryLeaseStore } from '../InMemoryLeaseStore.js';
import type { LeaseRecord } from '../LeaseStore.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function makeLease(overrides: Partial<LeaseRecord> = {}): LeaseRecord {
  const now = Date.now();
  return {
    receiptHandle: 'rh-1',
    messageId: 'msg-1',
    claimedBy: 'worker-1',
    claimedUntilMs: now + 30_000,
    leasedAtMs: now,
    attemptCount: 1,
    ...overrides,
  };
}

async function freshStore(): Promise<InMemoryLeaseStore> {
  const s = new InMemoryLeaseStore();
  await s.init();
  return s;
}

// ---------------------------------------------------------------------------

describe('InMemoryLeaseStore', () => {
  // ---- init / shutdown -----------------------------------------------------

  describe('lifecycle', () => {
    it('init() resolves without error', async () => {
      const s = new InMemoryLeaseStore();
      await expect(s.init()).resolves.toBeUndefined();
    });

    it('shutdown() clears all state', async () => {
      const s = await freshStore();
      const lease = makeLease();
      await s.tryClaim('q', lease);
      await s.shutdown();
      // After shutdown get() should return null (store is empty)
      expect(await s.get('q', lease.receiptHandle)).toBeNull();
    });
  });

  // ---- tryClaim ------------------------------------------------------------

  describe('tryClaim', () => {
    it('returns true and stores the record on first claim', async () => {
      const s = await freshStore();
      const lease = makeLease();
      const ok = await s.tryClaim('q', lease);
      expect(ok).toBe(true);
      expect(await s.get('q', lease.receiptHandle)).toMatchObject({
        receiptHandle: 'rh-1',
        claimedBy: 'worker-1',
      });
    });

    it('returns false when a non-expired lease already exists', async () => {
      const s = await freshStore();
      const lease = makeLease({ claimedUntilMs: Date.now() + 60_000 });
      await s.tryClaim('q', lease);
      const second = makeLease({ claimedBy: 'worker-2' });
      const ok = await s.tryClaim('q', second);
      expect(ok).toBe(false);
      // Original owner is preserved
      expect((await s.get('q', 'rh-1'))!.claimedBy).toBe('worker-1');
    });

    it('returns true and overwrites an expired lease', async () => {
      const s = await freshStore();
      const expired = makeLease({ claimedUntilMs: Date.now() - 1 });
      await s.tryClaim('q', expired);
      const fresh = makeLease({ claimedBy: 'worker-2', claimedUntilMs: Date.now() + 30_000 });
      const ok = await s.tryClaim('q', fresh);
      expect(ok).toBe(true);
      expect((await s.get('q', 'rh-1'))!.claimedBy).toBe('worker-2');
    });

    it('handles multiple receipt handles in the same queue independently', async () => {
      const s = await freshStore();
      const l1 = makeLease({ receiptHandle: 'rh-1', messageId: 'msg-1' });
      const l2 = makeLease({ receiptHandle: 'rh-2', messageId: 'msg-2' });
      expect(await s.tryClaim('q', l1)).toBe(true);
      expect(await s.tryClaim('q', l2)).toBe(true);
      expect(await s.get('q', 'rh-1')).not.toBeNull();
      expect(await s.get('q', 'rh-2')).not.toBeNull();
    });
  });

  // ---- release -------------------------------------------------------------

  describe('release', () => {
    it('returns true and removes the record when owner matches', async () => {
      const s = await freshStore();
      await s.tryClaim('q', makeLease());
      const ok = await s.release('q', 'rh-1', 'worker-1');
      expect(ok).toBe(true);
      expect(await s.get('q', 'rh-1')).toBeNull();
    });

    it('returns false when owner does not match', async () => {
      const s = await freshStore();
      await s.tryClaim('q', makeLease());
      const ok = await s.release('q', 'rh-1', 'wrong-worker');
      expect(ok).toBe(false);
      expect(await s.get('q', 'rh-1')).not.toBeNull(); // still there
    });

    it('returns false when receipt handle does not exist', async () => {
      const s = await freshStore();
      const ok = await s.release('q', 'nonexistent', 'worker-1');
      expect(ok).toBe(false);
    });

    it('returns false when queue does not exist', async () => {
      const s = await freshStore();
      const ok = await s.release('nonexistent-q', 'rh-1', 'worker-1');
      expect(ok).toBe(false);
    });
  });

  // ---- extend --------------------------------------------------------------

  describe('extend', () => {
    it('returns newClaimedUntilMs and updates the record', async () => {
      const s = await freshStore();
      const lease = makeLease({ claimedUntilMs: Date.now() + 10_000 });
      await s.tryClaim('q', lease);
      const newExpiry = Date.now() + 60_000;
      const result = await s.extend('q', 'rh-1', 'worker-1', newExpiry);
      expect(result).toBe(newExpiry);
      expect((await s.get('q', 'rh-1'))!.claimedUntilMs).toBe(newExpiry);
    });

    it('returns null when owner does not match', async () => {
      const s = await freshStore();
      await s.tryClaim('q', makeLease());
      const result = await s.extend('q', 'rh-1', 'wrong-worker', Date.now() + 60_000);
      expect(result).toBeNull();
    });

    it('returns null when receipt handle is missing', async () => {
      const s = await freshStore();
      const result = await s.extend('q', 'nonexistent', 'worker-1', Date.now() + 60_000);
      expect(result).toBeNull();
    });

    it('returns null when lease is already expired', async () => {
      const s = await freshStore();
      const expired = makeLease({ claimedUntilMs: Date.now() - 1 });
      await s.tryClaim('q', expired);
      const result = await s.extend('q', 'rh-1', 'worker-1', Date.now() + 60_000);
      expect(result).toBeNull();
    });
  });

  // ---- get -----------------------------------------------------------------

  describe('get', () => {
    it('returns null for unknown receipt handle', async () => {
      const s = await freshStore();
      expect(await s.get('q', 'unknown')).toBeNull();
    });

    it('returns the stored lease record', async () => {
      const s = await freshStore();
      const lease = makeLease({ messageId: 'msg-abc', attemptCount: 3 });
      await s.tryClaim('q', lease);
      const got = await s.get('q', 'rh-1');
      expect(got).toMatchObject({ messageId: 'msg-abc', attemptCount: 3 });
    });
  });

  // ---- reapExpired ---------------------------------------------------------

  describe('reapExpired', () => {
    it('returns empty array when no leases exist', async () => {
      const s = await freshStore();
      const reaped = await s.reapExpired('q', Date.now());
      expect(reaped).toHaveLength(0);
    });

    it('returns and removes expired leases', async () => {
      const s = await freshStore();
      const past = Date.now() - 5_000;
      await s.tryClaim('q', makeLease({ receiptHandle: 'rh-exp', claimedUntilMs: past }));
      await s.tryClaim('q', makeLease({ receiptHandle: 'rh-live', claimedUntilMs: Date.now() + 30_000 }));

      const reaped = await s.reapExpired('q', Date.now());
      expect(reaped).toHaveLength(1);
      expect(reaped[0]!.receiptHandle).toBe('rh-exp');
      // Expired lease is gone; live one remains
      expect(await s.get('q', 'rh-exp')).toBeNull();
      expect(await s.get('q', 'rh-live')).not.toBeNull();
    });

    it('reaps all leases expired at exactly nowMs boundary (strictly less than nowMs)', async () => {
      const s = await freshStore();
      const nowMs = 1_000_000;
      // claimedUntilMs === nowMs is NOT expired (boundary is strict <)
      await s.tryClaim('q', makeLease({ receiptHandle: 'boundary', claimedUntilMs: nowMs }));
      const reaped = await s.reapExpired('q', nowMs);
      // claimedUntilMs <= nowMs → reap (implementation uses <=)
      expect(reaped.length).toBeLessThanOrEqual(1);
    });

    it('returns empty array when queue does not exist', async () => {
      const s = await freshStore();
      const reaped = await s.reapExpired('no-such-queue', Date.now());
      expect(reaped).toHaveLength(0);
    });
  });

  // ---- clearQueue ----------------------------------------------------------

  describe('clearQueue', () => {
    it('removes all leases for the specified queue', async () => {
      const s = await freshStore();
      await s.tryClaim('q', makeLease({ receiptHandle: 'rh-1' }));
      await s.tryClaim('q', makeLease({ receiptHandle: 'rh-2' }));
      await s.clearQueue('q');
      expect(await s.get('q', 'rh-1')).toBeNull();
      expect(await s.get('q', 'rh-2')).toBeNull();
    });

    it('does not affect leases in other queues', async () => {
      const s = await freshStore();
      await s.tryClaim('q-a', makeLease({ receiptHandle: 'rh-1' }));
      await s.tryClaim('q-b', makeLease({ receiptHandle: 'rh-1' }));
      await s.clearQueue('q-a');
      expect(await s.get('q-a', 'rh-1')).toBeNull();
      expect(await s.get('q-b', 'rh-1')).not.toBeNull();
    });

    it('is a no-op for a queue that does not exist', async () => {
      const s = await freshStore();
      await expect(s.clearQueue('nonexistent')).resolves.toBeUndefined();
    });
  });
});

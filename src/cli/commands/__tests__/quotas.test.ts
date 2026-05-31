import {
  printRow,
  buildLimitsFromOpts,
  type QuotaRow,
  type QuotaSetOpts,
} from '../quotas.js';

describe('quotas CLI helpers', () => {
  describe('printRow — identity source', () => {
    it('prefers `identity` over `client_id`', () => {
      const out = printRow({
        identity: 'alice',
        client_id: 'bob',
        limits: {},
      });
      expect(out).toContain('client_id:        alice');
    });

    it('falls back to `client_id` when `identity` is absent', () => {
      const out = printRow({
        client_id: 'bob',
        limits: {},
      });
      expect(out).toContain('client_id:        bob');
    });

    it('renders `(unknown)` when both identity sources are absent', () => {
      const out = printRow({ limits: {} });
      expect(out).toContain('client_id:        (unknown)');
    });
  });

  describe('printRow — uncapped placeholders', () => {
    it('renders `(uncapped)` for produce/sec when undefined', () => {
      const out = printRow({ identity: 'a', limits: {} });
      expect(out).toContain('produce/sec:      (uncapped)');
    });

    it('renders `(uncapped)` for consume/sec when undefined', () => {
      const out = printRow({ identity: 'a', limits: {} });
      expect(out).toContain('consume/sec:      (uncapped)');
    });

    it('renders `(uncapped)` for storage bytes when undefined', () => {
      const out = printRow({ identity: 'a', limits: {} });
      expect(out).toContain('storage bytes:    (uncapped)');
    });

    it('renders numeric values when present', () => {
      const out = printRow({
        identity: 'a',
        limits: {
          produceMsgsPerSec: 100,
          consumeMsgsPerSec: 50,
          storageBytes: 1048576,
        },
      });
      expect(out).toContain('produce/sec:      100');
      expect(out).toContain('consume/sec:      50');
      expect(out).toContain('storage bytes:    1048576');
    });

    it('treats zero as a real value, NOT as `(uncapped)`', () => {
      const out = printRow({
        identity: 'a',
        limits: {
          produceMsgsPerSec: 0,
          consumeMsgsPerSec: 0,
          storageBytes: 0,
        },
      });
      expect(out).toContain('produce/sec:      0');
      expect(out).toContain('consume/sec:      0');
      expect(out).toContain('storage bytes:    0');
      expect(out).not.toContain('(uncapped)');
    });
  });

  describe('printRow — burst rows', () => {
    it('omits both burst rows when not set', () => {
      const out = printRow({ identity: 'a', limits: {} });
      expect(out).not.toContain('produce burst:');
      expect(out).not.toContain('consume burst:');
    });

    it('renders produce burst when set', () => {
      const out = printRow({
        identity: 'a',
        limits: { produceBurst: 200 },
      });
      expect(out).toContain('produce burst:    200');
    });

    it('renders consume burst when set', () => {
      const out = printRow({
        identity: 'a',
        limits: { consumeBurst: 75 },
      });
      expect(out).toContain('consume burst:    75');
    });

    it('renders a zero burst value (does not treat 0 as missing)', () => {
      const out = printRow({
        identity: 'a',
        limits: { produceBurst: 0, consumeBurst: 0 },
      });
      expect(out).toContain('produce burst:    0');
      expect(out).toContain('consume burst:    0');
    });
  });

  describe('printRow — usage block', () => {
    it('omits the usage block when `usage` is undefined', () => {
      const out = printRow({ identity: 'a', limits: {} });
      expect(out).not.toContain('usage:');
    });

    it('renders numeric token counts', () => {
      const out = printRow({
        identity: 'a',
        limits: {},
        usage: {
          produceTokensAvailable: 42,
          consumeTokensAvailable: 7,
          storageBytes: 1024,
        },
      });
      expect(out).toContain('produceTokens=42');
      expect(out).toContain('consumeTokens=7');
      expect(out).toContain('storage=1024B');
    });

    it('renders `n/a` for null token counts', () => {
      const out = printRow({
        identity: 'a',
        limits: {},
        usage: {
          produceTokensAvailable: null,
          consumeTokensAvailable: null,
          storageBytes: 0,
        },
      });
      expect(out).toContain('produceTokens=n/a');
      expect(out).toContain('consumeTokens=n/a');
      expect(out).toContain('storage=0B');
    });

    it('mixes null and numeric token counts independently', () => {
      const out = printRow({
        identity: 'a',
        limits: {},
        usage: {
          produceTokensAvailable: 10,
          consumeTokensAvailable: null,
          storageBytes: 512,
        },
      });
      expect(out).toContain('produceTokens=10');
      expect(out).toContain('consumeTokens=n/a');
    });
  });

  describe('buildLimitsFromOpts', () => {
    it('returns an empty object for empty opts', () => {
      expect(buildLimitsFromOpts({})).toEqual({});
    });

    it('maps `produce` to `produceMsgsPerSec`', () => {
      expect(buildLimitsFromOpts({ produce: 100 })).toEqual({
        produceMsgsPerSec: 100,
      });
    });

    it('maps `consume` to `consumeMsgsPerSec`', () => {
      expect(buildLimitsFromOpts({ consume: 50 })).toEqual({
        consumeMsgsPerSec: 50,
      });
    });

    it('maps `storage` to `storageBytes`', () => {
      expect(buildLimitsFromOpts({ storage: 1048576 })).toEqual({
        storageBytes: 1048576,
      });
    });

    it('preserves `produceBurst` and `consumeBurst` keys', () => {
      expect(
        buildLimitsFromOpts({ produceBurst: 200, consumeBurst: 75 }),
      ).toEqual({ produceBurst: 200, consumeBurst: 75 });
    });

    it('combines multiple options into a single limits object', () => {
      const opts: QuotaSetOpts = {
        produce: 100,
        consume: 50,
        storage: 1024,
        produceBurst: 200,
        consumeBurst: 75,
      };
      expect(buildLimitsFromOpts(opts)).toEqual({
        produceMsgsPerSec: 100,
        consumeMsgsPerSec: 50,
        storageBytes: 1024,
        produceBurst: 200,
        consumeBurst: 75,
      });
    });

    it('treats zero as a valid value (does NOT strip it)', () => {
      expect(buildLimitsFromOpts({ produce: 0 })).toEqual({
        produceMsgsPerSec: 0,
      });
      expect(buildLimitsFromOpts({ storage: 0 })).toEqual({
        storageBytes: 0,
      });
    });

    it('does not introduce unset keys', () => {
      const limits = buildLimitsFromOpts({ produce: 100 });
      expect('consumeMsgsPerSec' in limits).toBe(false);
      expect('storageBytes' in limits).toBe(false);
      expect('produceBurst' in limits).toBe(false);
      expect('consumeBurst' in limits).toBe(false);
    });
  });

  describe('printRow — row identity that asserts an empty-rendered row matches the full template', () => {
    it('emits exactly four lines for a row with no burst and no usage', () => {
      const row: QuotaRow = {
        identity: 'minimal',
        limits: { produceMsgsPerSec: 1, consumeMsgsPerSec: 1, storageBytes: 1 },
      };
      expect(printRow(row).split('\n')).toHaveLength(4);
    });

    it('emits seven lines for a row with both bursts and usage', () => {
      const out = printRow({
        identity: 'full',
        limits: {
          produceMsgsPerSec: 1,
          consumeMsgsPerSec: 1,
          storageBytes: 1,
          produceBurst: 1,
          consumeBurst: 1,
        },
        usage: {
          produceTokensAvailable: 1,
          consumeTokensAvailable: 1,
          storageBytes: 1,
        },
      });
      expect(out.split('\n')).toHaveLength(7);
    });
  });
});


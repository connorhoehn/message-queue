import {
  buildJoinPath,
  buildJoinPayload,
  buildLeavePath,
  buildLeavePayload,
  buildDescribePath,
  buildOffsetsPath,
  buildCommitOffsetPayload,
  type JoinGroupOpts,
} from '../consumer-groups.js';

describe('consumer-groups CLI helpers', () => {
  describe('buildJoinPath', () => {
    it('embeds the group id in the standard join path', () => {
      expect(buildJoinPath('orders')).toBe('/api/v1/consumer-groups/orders/join');
    });

    it('passes group id through verbatim (no encoding — caller responsibility)', () => {
      // Documents current behavior: special chars are NOT URL-encoded.
      expect(buildJoinPath('a b')).toBe('/api/v1/consumer-groups/a b/join');
      expect(buildJoinPath('grp/with/slash')).toBe(
        '/api/v1/consumer-groups/grp/with/slash/join',
      );
    });

    it('preserves an empty group id literally (still emits the surrounding path)', () => {
      expect(buildJoinPath('')).toBe('/api/v1/consumer-groups//join');
    });
  });

  describe('buildJoinPayload', () => {
    const baseOpts: JoinGroupOpts = { strategy: 'range' };

    it('returns an object with both fields populated', () => {
      expect(buildJoinPayload('c1', baseOpts)).toEqual({
        consumer_id: 'c1',
        strategy: 'range',
      });
    });

    it('threads the consumer id through unchanged', () => {
      expect(buildJoinPayload('worker-7.fifo', baseOpts).consumer_id).toBe(
        'worker-7.fifo',
      );
    });

    it('honors a non-default strategy', () => {
      expect(buildJoinPayload('c1', { strategy: 'round-robin' })).toEqual({
        consumer_id: 'c1',
        strategy: 'round-robin',
      });
    });

    it('passes arbitrary strategy strings through (no whitelist enforced client-side)', () => {
      // Server-side decides what is valid. Documents the contract.
      expect(buildJoinPayload('c1', { strategy: 'novel-strategy' }).strategy).toBe(
        'novel-strategy',
      );
    });
  });

  describe('buildLeavePath / buildLeavePayload', () => {
    it('buildLeavePath embeds the group id in the standard leave path', () => {
      expect(buildLeavePath('orders')).toBe('/api/v1/consumer-groups/orders/leave');
    });

    it('buildLeavePayload returns only the consumer id (no strategy)', () => {
      // Leave does NOT carry a strategy — that's a join-only concern.
      expect(buildLeavePayload('c1')).toEqual({ consumer_id: 'c1' });
    });

    it('buildLeavePayload preserves an empty consumer id', () => {
      expect(buildLeavePayload('').consumer_id).toBe('');
    });
  });

  describe('buildDescribePath', () => {
    it('returns the bare group resource path', () => {
      expect(buildDescribePath('orders')).toBe('/api/v1/consumer-groups/orders');
    });

    it('has no trailing slash', () => {
      expect(buildDescribePath('orders').endsWith('/')).toBe(false);
    });
  });

  describe('buildOffsetsPath', () => {
    it('returns the group offsets subresource path', () => {
      expect(buildOffsetsPath('orders')).toBe(
        '/api/v1/consumer-groups/orders/offsets',
      );
    });

    it('is reused by commit-offset (POST) and get-offsets (GET) — single source of truth', () => {
      // If this ever forks into two different paths it should be a deliberate change
      // caught by this test, not a silent drift.
      const path = buildOffsetsPath('grp');
      expect(path).toBe('/api/v1/consumer-groups/grp/offsets');
    });
  });

  describe('buildCommitOffsetPayload', () => {
    it('parses partition and offset as base-10 integers', () => {
      expect(buildCommitOffsetPayload('3', '17')).toEqual({
        partition: 3,
        offset: 17,
      });
    });

    it('parses leading-zero strings as decimal (base-10 guard)', () => {
      // Without the explicit `10` radix this could be octal on legacy runtimes.
      expect(buildCommitOffsetPayload('010', '008')).toEqual({
        partition: 10,
        offset: 8,
      });
    });

    it('stops parsing at the first non-digit (parseInt semantics)', () => {
      // Documents current behavior: trailing junk is silently dropped.
      expect(buildCommitOffsetPayload('3x', '17abc')).toEqual({
        partition: 3,
        offset: 17,
      });
    });

    it('returns NaN for non-numeric input (documents parseInt behavior)', () => {
      // A future refactor that adopts Number() would reject these inputs entirely;
      // this test pins the current contract.
      const payload = buildCommitOffsetPayload('abc', 'def');
      expect(payload.partition).toBeNaN();
      expect(payload.offset).toBeNaN();
    });

    it('parses negative integers', () => {
      // Server-side validation is responsible for rejecting these; the CLI
      // helper passes the wire value through unchanged.
      expect(buildCommitOffsetPayload('-1', '-2')).toEqual({
        partition: -1,
        offset: -2,
      });
    });
  });
});

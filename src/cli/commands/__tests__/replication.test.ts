import { parsePair, formatStatuses } from '../replication.js';

describe('replication CLI helpers', () => {
  describe('parsePair', () => {
    it('splits source and target on the first colon', () => {
      expect(parsePair('us-east-1:us-west-2')).toEqual({
        source_cluster_id: 'us-east-1',
        target_cluster_id: 'us-west-2',
      });
    });

    it('rejects input without a colon', () => {
      expect(() => parsePair('us-east-1')).toThrow(/source_cluster_id.*target_cluster_id/);
    });

    it('rejects an empty source', () => {
      expect(() => parsePair(':us-west-2')).toThrow(/source_cluster_id.*target_cluster_id/);
    });

    it('rejects an empty target', () => {
      expect(() => parsePair('us-east-1:')).toThrow(/source_cluster_id.*target_cluster_id/);
    });
  });

  describe('formatStatuses', () => {
    it('prints "no pairs configured" for an empty list', () => {
      expect(formatStatuses([])).toBe('no pairs configured');
    });

    it('renders pair identity, active flag, queues, and lag', () => {
      const out = formatStatuses([
        {
          source_cluster_id: 'us-east-1',
          target_cluster_id: 'us-west-2',
          active: true,
          policy: { name: 'async' },
          queues: ['orders', 'invoices'],
          lag_ms: 1234,
          last_mutation_at: 1700000000000,
          stats: [{ partition: '0', lag: 5, opaque: false }],
        },
      ]);
      expect(out).toContain('pair:            us-east-1:us-west-2');
      expect(out).toContain('active:          true');
      expect(out).toContain('queues:          orders, invoices');
      expect(out).toContain('policy:          async');
      expect(out).toContain('lag_ms:          1234');
      expect(out).toContain('partition=0 lag=5');
    });

    it('handles null last_mutation_at, missing policy, and empty queues', () => {
      const out = formatStatuses([
        {
          source_cluster_id: 'a',
          target_cluster_id: 'b',
          active: false,
          queues: [],
          lag_ms: 0,
          last_mutation_at: null,
          stats: [],
        },
      ]);
      expect(out).toContain('queues:          (none)');
      expect(out).toContain('policy:          (default)');
      expect(out).toContain('last_mutation:   (none)');
    });
  });
});

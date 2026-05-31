import {
  computeQueueTotals,
  filterNonEmpty,
  formatAggregateHeader,
  formatPerQueueTable,
  formatSingleQueueView,
  parseCounter,
  truncateName,
  type QueueRow,
} from '../admin.js';

const row = (overrides: Partial<QueueRow> = {}): QueueRow => ({
  name: 'q',
  available: 0,
  inFlight: 0,
  delayed: 0,
  dlqDepth: 0,
  oldestAgeSec: 0,
  ...overrides,
});

describe('admin CLI helpers', () => {
  describe('parseCounter', () => {
    it('returns 0 when the metric is absent', () => {
      const text = 'other_metric 5\n';
      expect(parseCounter(text, 'missing_metric')).toBe(0);
    });

    it('returns 0 on empty input', () => {
      expect(parseCounter('', 'anything')).toBe(0);
    });

    it('skips HELP and TYPE comment lines', () => {
      const text = [
        '# HELP messages_sent_total Counter of sent messages',
        '# TYPE messages_sent_total counter',
        'messages_sent_total 42',
      ].join('\n');
      expect(parseCounter(text, 'messages_sent_total')).toBe(42);
    });

    it('parses an unlabeled counter value', () => {
      const text = 'messages_sent_total 1234\n';
      expect(parseCounter(text, 'messages_sent_total')).toBe(1234);
    });

    it('parses scientific notation', () => {
      const text = 'big_counter 1.5e+10\n';
      expect(parseCounter(text, 'big_counter')).toBe(1.5e10);
    });

    it('parses fractional values', () => {
      const text = 'gauge_thing 3.14\n';
      expect(parseCounter(text, 'gauge_thing')).toBeCloseTo(3.14);
    });

    it('does NOT match a prefix-collision metric name', () => {
      // `messages_sent_total_bogus` shares a prefix with `messages_sent_total`
      // but is a distinct metric. The helper must not return its value.
      const text = 'messages_sent_total_bogus 99\nmessages_sent_total 7\n';
      expect(parseCounter(text, 'messages_sent_total')).toBe(7);
    });

    it('returns 0 when only a prefix-collision metric exists', () => {
      const text = 'messages_sent_total_bogus 99\n';
      expect(parseCounter(text, 'messages_sent_total')).toBe(0);
    });

    it('returns the first matching line when multiple match', () => {
      const text = 'http_requests_total 10\nhttp_requests_total 20\n';
      expect(parseCounter(text, 'http_requests_total')).toBe(10);
    });

    it('filters by labels — all labels must match', () => {
      const text = [
        'queue_depth{queue="alpha",region="us-east-1"} 5',
        'queue_depth{queue="beta",region="us-east-1"} 11',
      ].join('\n');
      expect(
        parseCounter(text, 'queue_depth', { queue: 'beta', region: 'us-east-1' }),
      ).toBe(11);
    });

    it('filters by labels — rejects lines missing one label', () => {
      const text = 'queue_depth{queue="alpha"} 5\n';
      expect(
        parseCounter(text, 'queue_depth', { queue: 'alpha', region: 'us-east-1' }),
      ).toBe(0);
    });

    it('returns 0 when no labeled line matches the supplied labels', () => {
      const text = 'queue_depth{queue="alpha"} 5\n';
      expect(parseCounter(text, 'queue_depth', { queue: 'beta' })).toBe(0);
    });
  });

  describe('computeQueueTotals', () => {
    it('returns all zeros for an empty row list', () => {
      expect(computeQueueTotals([])).toEqual({
        available: 0,
        inFlight: 0,
        delayed: 0,
        dlqDepth: 0,
      });
    });

    it('sums a single row exactly', () => {
      expect(
        computeQueueTotals([row({ available: 5, inFlight: 2, delayed: 1, dlqDepth: 3 })]),
      ).toEqual({ available: 5, inFlight: 2, delayed: 1, dlqDepth: 3 });
    });

    it('sums multiple rows across all four counters independently', () => {
      const totals = computeQueueTotals([
        row({ available: 10, dlqDepth: 1 }),
        row({ available: 4, inFlight: 7 }),
        row({ delayed: 12, dlqDepth: 4 }),
      ]);
      expect(totals).toEqual({ available: 14, inFlight: 7, delayed: 12, dlqDepth: 5 });
    });

    it('ignores oldestAgeSec — it is per-queue only, not a total', () => {
      const totals = computeQueueTotals([
        row({ available: 1, oldestAgeSec: 999 }),
        row({ available: 1, oldestAgeSec: 1 }),
      ]);
      expect(totals).toEqual({ available: 2, inFlight: 0, delayed: 0, dlqDepth: 0 });
    });
  });

  describe('filterNonEmpty', () => {
    it('drops a row with all four counters at zero', () => {
      expect(filterNonEmpty([row({ name: 'idle', oldestAgeSec: 60 })])).toEqual([]);
    });

    it('keeps a row with any one of available / inFlight / delayed / dlqDepth nonzero', () => {
      const rows: QueueRow[] = [
        row({ name: 'a', available: 1 }),
        row({ name: 'b', inFlight: 1 }),
        row({ name: 'c', delayed: 1 }),
        row({ name: 'd', dlqDepth: 1 }),
      ];
      expect(filterNonEmpty(rows).map((r) => r.name)).toEqual(['a', 'b', 'c', 'd']);
    });

    it('returns an empty list when given an empty list', () => {
      expect(filterNonEmpty([])).toEqual([]);
    });

    it('preserves input order on the surviving rows', () => {
      const rows: QueueRow[] = [
        row({ name: 'zero-1' }),
        row({ name: 'live-1', available: 1 }),
        row({ name: 'zero-2' }),
        row({ name: 'live-2', dlqDepth: 1 }),
      ];
      expect(filterNonEmpty(rows).map((r) => r.name)).toEqual(['live-1', 'live-2']);
    });
  });

  describe('truncateName', () => {
    it('returns the name unchanged when it is shorter than maxLen', () => {
      expect(truncateName('short', 10)).toBe('short');
    });

    it('returns the name unchanged when it is exactly maxLen characters', () => {
      const name = 'a'.repeat(34);
      expect(truncateName(name, 34)).toBe(name);
    });

    it('truncates to (maxLen-3) chars and appends "..." when over the limit', () => {
      const name = 'a'.repeat(50);
      const result = truncateName(name, 34);
      expect(result).toBe('a'.repeat(31) + '...');
      expect(result.length).toBe(34);
    });

    it('produces a 34-char output for any name length > 34 with maxLen=34', () => {
      for (const len of [35, 50, 100]) {
        const result = truncateName('x'.repeat(len), 34);
        expect(result.length).toBe(34);
        expect(result.endsWith('...')).toBe(true);
      }
    });
  });

  describe('formatSingleQueueView', () => {
    it('emits all 8 labeled lines plus blank separator after the header', () => {
      const out = formatSingleQueueView(
        row({ name: 'orders', available: 5, inFlight: 2, delayed: 1, dlqDepth: 0, oldestAgeSec: 12 }),
        { sent: 0.5, recv: 0.5 },
      );
      const lines = out.split('\n');
      expect(lines[0]).toBe('=== Queue: orders ===');
      expect(lines[1]).toBe('');
      expect(lines[2]).toBe('Depth (available):    5');
      expect(lines[3]).toBe('In-Flight:            2');
      expect(lines[4]).toBe('Delayed:              1');
      expect(lines[5]).toBe('DLQ Depth:            0');
      expect(lines[6]).toBe('Oldest Message Age:   12s');
      expect(lines[7]).toBe('Sent /sec (global):   0.50');
      expect(lines[8]).toBe('Recv /sec (global):   0.50');
      expect(lines).toHaveLength(9);
    });

    it('formats oldestAgeSec as a rounded integer with the "s" suffix', () => {
      const out = formatSingleQueueView(
        row({ name: 'x', oldestAgeSec: 12.7 }),
        { sent: 0, recv: 0 },
      );
      expect(out).toContain('Oldest Message Age:   13s');
    });

    it('formats rates to exactly two decimal places (global annotation)', () => {
      const out = formatSingleQueueView(row({ name: 'x' }), { sent: 1.234, recv: 0 });
      expect(out).toContain('Sent /sec (global):   1.23');
      expect(out).toContain('Recv /sec (global):   0.00');
    });
  });

  describe('formatAggregateHeader', () => {
    it('reports zero counters and Total Queues=0 for an empty row list', () => {
      const out = formatAggregateHeader(
        [],
        { available: 0, inFlight: 0, delayed: 0, dlqDepth: 0 },
        { sent: 0, recv: 0 },
      );
      const lines = out.split('\n');
      expect(lines[0]).toBe('=== Message Queue Service Stats ===');
      expect(lines[1]).toBe('');
      expect(lines[2]).toBe('Total Queues:         0');
      expect(lines[3]).toBe('Messages Available:   0');
      expect(lines[4]).toBe('Messages In-Flight:   0');
      expect(lines[5]).toBe('Messages Delayed:     0');
      expect(lines[6]).toBe('DLQ Depth (total):    0');
      expect(lines[7]).toBe('Sent /sec (sampled):  0.00');
      expect(lines[8]).toBe('Recv /sec (sampled):  0.00');
    });

    it('uses the "(sampled)" annotation on the aggregate rates (not "(global)")', () => {
      const out = formatAggregateHeader(
        [row({ name: 'a' })],
        { available: 0, inFlight: 0, delayed: 0, dlqDepth: 0 },
        { sent: 12.5, recv: 7 },
      );
      expect(out).toContain('Sent /sec (sampled):  12.50');
      expect(out).toContain('Recv /sec (sampled):  7.00');
      expect(out).not.toContain('(global)');
    });

    it('reflects the row count and supplied totals', () => {
      const rows: QueueRow[] = [row({ name: 'a' }), row({ name: 'b' }), row({ name: 'c' })];
      const totals = { available: 17, inFlight: 3, delayed: 0, dlqDepth: 2 };
      const out = formatAggregateHeader(rows, totals, { sent: 0, recv: 0 });
      expect(out).toContain('Total Queues:         3');
      expect(out).toContain('Messages Available:   17');
      expect(out).toContain('Messages In-Flight:   3');
      expect(out).toContain('DLQ Depth (total):    2');
    });
  });

  describe('formatPerQueueTable', () => {
    it('emits the leading blank line, banner, blank, header, and divider', () => {
      const out = formatPerQueueTable([row({ name: 'q1', available: 1, oldestAgeSec: 4 })]);
      const lines = out.split('\n');
      expect(lines[0]).toBe('');
      expect(lines[1]).toBe('=== Per-Queue ===');
      expect(lines[2]).toBe('');
      expect(lines[3]).toBe(
        'Queue'.padEnd(36) +
          'Avail'.padEnd(8) +
          'InFlt'.padEnd(8) +
          'Delay'.padEnd(8) +
          'DLQ'.padEnd(8) +
          'OldestAge',
      );
      expect(lines[4]).toBe('-'.repeat(75));
    });

    it('formats one row per input with fixed column widths', () => {
      const out = formatPerQueueTable([
        row({ name: 'orders', available: 5, inFlight: 2, delayed: 0, dlqDepth: 1, oldestAgeSec: 12 }),
      ]);
      const dataLine = out.split('\n')[5];
      expect(dataLine).toBe(
        'orders'.padEnd(36) +
          '5'.padEnd(8) +
          '2'.padEnd(8) +
          '0'.padEnd(8) +
          '1'.padEnd(8) +
          '12s',
      );
    });

    it('truncates long queue names to 34 chars (substring(0,31) + "...") then pads to width 36', () => {
      const longName = 'q'.repeat(50);
      const out = formatPerQueueTable([row({ name: longName, available: 1 })]);
      const dataLine = out.split('\n')[5];
      expect(dataLine.startsWith('q'.repeat(31) + '...')).toBe(true);
      expect(dataLine.substring(0, 36)).toBe(('q'.repeat(31) + '...').padEnd(36));
    });

    it('emits multiple rows in input order, one per line', () => {
      const out = formatPerQueueTable([
        row({ name: 'a', available: 1 }),
        row({ name: 'b', available: 2 }),
        row({ name: 'c', available: 3 }),
      ]);
      const lines = out.split('\n');
      expect(lines).toHaveLength(8);
      expect(lines[5].startsWith('a'.padEnd(36) + '1'.padEnd(8))).toBe(true);
      expect(lines[6].startsWith('b'.padEnd(36) + '2'.padEnd(8))).toBe(true);
      expect(lines[7].startsWith('c'.padEnd(36) + '3'.padEnd(8))).toBe(true);
    });
  });
});

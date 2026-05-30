import { parseCounter } from '../admin.js';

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
});

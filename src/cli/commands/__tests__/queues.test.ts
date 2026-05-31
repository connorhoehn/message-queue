import {
  buildListPath,
  buildCreatePayload,
  formatQueueList,
  type CreateQueueOpts,
} from '../queues.js';

describe('queues CLI helpers', () => {
  describe('buildListPath', () => {
    it('returns the bare list path when no prefix is supplied', () => {
      expect(buildListPath()).toBe('/api/v1/queues');
    });

    it('returns the bare list path when prefix is explicitly undefined', () => {
      expect(buildListPath(undefined)).toBe('/api/v1/queues');
    });

    it('returns the bare list path when prefix is empty string (falsy)', () => {
      // Commander passes the literal default — an empty string is falsy, so
      // we treat it the same as "no prefix" rather than emitting `?prefix=`.
      expect(buildListPath('')).toBe('/api/v1/queues');
    });

    it('appends a prefix query param when a prefix is supplied', () => {
      expect(buildListPath('app-')).toBe('/api/v1/queues?prefix=app-');
    });

    it('passes prefix through verbatim (no encoding — caller responsibility)', () => {
      // Documenting current behavior: special chars are NOT URL-encoded.
      // Server-side routing handles the parse; if a regression ever
      // adds encoding here, this test will catch it.
      expect(buildListPath('a b')).toBe('/api/v1/queues?prefix=a b');
      expect(buildListPath('a&b=c')).toBe('/api/v1/queues?prefix=a&b=c');
    });
  });

  describe('buildCreatePayload', () => {
    const baseOpts: CreateQueueOpts = {
      visibilityTimeout: '30',
      retentionPeriod: '345600',
      delay: '0',
    };

    it('parses the three numeric options as base-10 integers', () => {
      const payload = buildCreatePayload('my-queue', baseOpts);
      expect(payload).toEqual({
        queue_name: 'my-queue',
        configuration: {
          fifo_queue: false,
          visibility_timeout_seconds: 30,
          message_retention_period_seconds: 345600,
          delay_seconds: 0,
        },
      });
    });

    it('threads the queue name through unchanged', () => {
      const payload = buildCreatePayload('my-queue.fifo', baseOpts);
      expect(payload.queue_name).toBe('my-queue.fifo');
    });

    it('defaults fifo_queue to false when --fifo is omitted', () => {
      const payload = buildCreatePayload('q', baseOpts);
      expect(payload.configuration.fifo_queue).toBe(false);
    });

    it('defaults fifo_queue to false when --fifo is explicitly false', () => {
      const payload = buildCreatePayload('q', { ...baseOpts, fifo: false });
      expect(payload.configuration.fifo_queue).toBe(false);
    });

    it('sets fifo_queue to true when --fifo is passed', () => {
      const payload = buildCreatePayload('q.fifo', { ...baseOpts, fifo: true });
      expect(payload.configuration.fifo_queue).toBe(true);
    });

    it('honors a custom visibility timeout', () => {
      const payload = buildCreatePayload('q', { ...baseOpts, visibilityTimeout: '120' });
      expect(payload.configuration.visibility_timeout_seconds).toBe(120);
    });

    it('honors a custom retention period', () => {
      const payload = buildCreatePayload('q', { ...baseOpts, retentionPeriod: '60' });
      expect(payload.configuration.message_retention_period_seconds).toBe(60);
    });

    it('honors a custom delay', () => {
      const payload = buildCreatePayload('q', { ...baseOpts, delay: '15' });
      expect(payload.configuration.delay_seconds).toBe(15);
    });

    it('returns NaN for non-numeric input (documents parseInt behavior)', () => {
      // parseInt('abc', 10) === NaN. We document this so a future regression
      // (e.g. someone wrapping with Number() instead) is caught explicitly.
      const payload = buildCreatePayload('q', {
        ...baseOpts,
        visibilityTimeout: 'abc',
      });
      expect(payload.configuration.visibility_timeout_seconds).toBeNaN();
    });

    it('stops parsing at the first non-digit (parseInt semantics)', () => {
      // parseInt('30s', 10) === 30 — strict Number() would reject this.
      const payload = buildCreatePayload('q', {
        ...baseOpts,
        delay: '30s',
      });
      expect(payload.configuration.delay_seconds).toBe(30);
    });

    it('parses leading zeros as decimal (base-10 guard)', () => {
      // Without the explicit `10` radix this could be octal on legacy runtimes.
      const payload = buildCreatePayload('q', {
        ...baseOpts,
        visibilityTimeout: '010',
      });
      expect(payload.configuration.visibility_timeout_seconds).toBe(10);
    });
  });

  describe('formatQueueList', () => {
    it('returns a single "No queues found" line for an empty array', () => {
      expect(formatQueueList([])).toEqual(['No queues found']);
    });

    it('renders a header + one indented row for a single-queue list', () => {
      expect(formatQueueList(['only-queue'])).toEqual([
        'Queues:',
        '  - only-queue',
      ]);
    });

    it('renders all queues in input order', () => {
      expect(formatQueueList(['q1', 'q2', 'q3'])).toEqual([
        'Queues:',
        '  - q1',
        '  - q2',
        '  - q3',
      ]);
    });

    it('preserves whitespace and special characters in queue names', () => {
      expect(formatQueueList(['q with space', 'q.fifo'])).toEqual([
        'Queues:',
        '  - q with space',
        '  - q.fifo',
      ]);
    });

    it('does not mutate the input array', () => {
      const input = ['a', 'b'];
      const snapshot = [...input];
      formatQueueList(input);
      expect(input).toEqual(snapshot);
    });
  });
});

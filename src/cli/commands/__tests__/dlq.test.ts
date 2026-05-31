import {
  filterDlqQueues,
  formatDlqList,
  buildRedrivePayload,
} from '../dlq.js';

describe('dlq CLI helpers', () => {
  describe('filterDlqQueues', () => {
    it('returns an empty array for an empty input', () => {
      expect(filterDlqQueues([])).toEqual([]);
    });

    it('returns an empty array when no queues match', () => {
      expect(filterDlqQueues(['orders', 'audit-log', 'webhooks'])).toEqual([]);
    });

    it('keeps lowercase "dlq" matches', () => {
      expect(filterDlqQueues(['orders-dlq', 'audit-log'])).toEqual(['orders-dlq']);
    });

    it('keeps uppercase "DLQ" matches', () => {
      expect(filterDlqQueues(['ORDERS-DLQ', 'audit-log'])).toEqual(['ORDERS-DLQ']);
    });

    it('keeps mixed-case names if they contain "dlq" or "DLQ" verbatim', () => {
      // Documenting current behavior: the filter is case-SENSITIVE on the
      // substring — `MyDlq` does NOT match because neither "dlq" (all lower)
      // nor "DLQ" (all upper) appears as a substring. If a future refactor
      // adds toLowerCase(), this test pins the regression.
      expect(filterDlqQueues(['MyDlq', 'orders-dlq', 'AUDIT-DLQ'])).toEqual([
        'orders-dlq',
        'AUDIT-DLQ',
      ]);
    });

    it('matches "dlq" as a substring anywhere in the name', () => {
      // The filter uses .includes(), not a prefix/suffix match. Names like
      // `kdlqx` or `my-dlq-archive` are intentionally captured.
      expect(filterDlqQueues(['kdlqx', 'my-dlq-archive', 'orders'])).toEqual([
        'kdlqx',
        'my-dlq-archive',
      ]);
    });

    it('preserves input order in the output', () => {
      expect(
        filterDlqQueues(['z-dlq', 'orders', 'a-DLQ', 'audit', 'm-dlq']),
      ).toEqual(['z-dlq', 'a-DLQ', 'm-dlq']);
    });

    it('does not mutate the input array', () => {
      const input = ['orders-dlq', 'audit-log', 'webhooks-DLQ'];
      const snapshot = [...input];
      filterDlqQueues(input);
      expect(input).toEqual(snapshot);
    });
  });

  describe('formatDlqList', () => {
    it('returns the empty-state hint line for an empty array', () => {
      expect(formatDlqList([])).toEqual([
        'No DLQ queues found (hint: queues containing "dlq" or "DLQ")',
      ]);
    });

    it('renders a header + one indented row for a single-queue list', () => {
      expect(formatDlqList(['only-dlq'])).toEqual([
        'Dead-letter queues:',
        '  - only-dlq',
      ]);
    });

    it('renders all queues in input order', () => {
      expect(formatDlqList(['a-dlq', 'b-DLQ', 'c-dlq'])).toEqual([
        'Dead-letter queues:',
        '  - a-dlq',
        '  - b-DLQ',
        '  - c-dlq',
      ]);
    });

    it('preserves whitespace and special characters in queue names', () => {
      expect(formatDlqList(['queue with space-dlq', 'order.DLQ'])).toEqual([
        'Dead-letter queues:',
        '  - queue with space-dlq',
        '  - order.DLQ',
      ]);
    });

    it('does not mutate the input array', () => {
      const input = ['a-dlq', 'b-DLQ'];
      const snapshot = [...input];
      formatDlqList(input);
      expect(input).toEqual(snapshot);
    });
  });

  describe('buildRedrivePayload', () => {
    it('parses max_messages as a base-10 integer', () => {
      expect(buildRedrivePayload('orders', '100')).toEqual({
        target_queue_name: 'orders',
        max_messages: 100,
      });
    });

    it('threads the target queue name through unchanged', () => {
      expect(buildRedrivePayload('audit-log', '50').target_queue_name).toBe('audit-log');
    });

    it('preserves FIFO suffixes on the target queue name', () => {
      expect(buildRedrivePayload('orders.fifo', '10').target_queue_name).toBe(
        'orders.fifo',
      );
    });

    it('parses leading zeros as decimal (base-10 guard)', () => {
      // Without the explicit `10` radix this could be octal on legacy runtimes.
      expect(buildRedrivePayload('q', '010').max_messages).toBe(10);
    });

    it('stops parsing at the first non-digit (parseInt semantics)', () => {
      // parseInt('100msgs', 10) === 100 — strict Number() would reject this.
      // Pinning current behavior so a future refactor is intentional.
      expect(buildRedrivePayload('q', '100msgs').max_messages).toBe(100);
    });

    it('returns NaN for non-numeric input (documents parseInt behavior)', () => {
      // parseInt('abc', 10) === NaN. Documents the silent-coerce footgun so
      // a future regression (e.g. wrapping with Number() instead) is caught.
      expect(buildRedrivePayload('q', 'abc').max_messages).toBeNaN();
    });

    it('preserves whitespace/special chars in the target queue name', () => {
      // The helper does no validation — the wire layer / server handles
      // queue-name policy. Documents pass-through behavior.
      expect(buildRedrivePayload('queue with space', '1').target_queue_name).toBe(
        'queue with space',
      );
    });
  });
});

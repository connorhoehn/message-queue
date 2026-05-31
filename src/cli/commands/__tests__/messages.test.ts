import {
  buildSendRequest,
  buildReceiveQuery,
  type SendOpts,
  type ReceiveOpts,
} from '../messages.js';

describe('messages CLI helpers', () => {
  describe('buildSendRequest', () => {
    it('returns only message_body for empty opts', () => {
      expect(buildSendRequest('hello', {})).toEqual({ message_body: 'hello' });
    });

    it('preserves the body string verbatim (no stringification)', () => {
      const body = '{"json":"in a string"}';
      const result = buildSendRequest(body, {});
      expect(result.message_body).toBe(body);
    });

    it('preserves empty-string body verbatim', () => {
      expect(buildSendRequest('', {})).toEqual({ message_body: '' });
    });

    it('parses --delay as an integer into delay_seconds', () => {
      expect(buildSendRequest('m', { delay: '5' })).toEqual({
        message_body: 'm',
        delay_seconds: 5,
      });
    });

    it('parses a multi-digit --delay correctly', () => {
      expect(buildSendRequest('m', { delay: '900' })).toEqual({
        message_body: 'm',
        delay_seconds: 900,
      });
    });

    it('maps --group-id to message_group_id', () => {
      expect(buildSendRequest('m', { groupId: 'orders-1' })).toEqual({
        message_body: 'm',
        message_group_id: 'orders-1',
      });
    });

    it('maps --dedup-id to message_deduplication_id', () => {
      expect(buildSendRequest('m', { dedupId: 'tx-42' })).toEqual({
        message_body: 'm',
        message_deduplication_id: 'tx-42',
      });
    });

    it('combines all opts into a single request body', () => {
      const opts: SendOpts = {
        delay: '10',
        groupId: 'g1',
        dedupId: 'd1',
      };
      expect(buildSendRequest('payload', opts)).toEqual({
        message_body: 'payload',
        delay_seconds: 10,
        message_group_id: 'g1',
        message_deduplication_id: 'd1',
      });
    });

    it('preserves --delay 0 (string "0" is truthy in JS)', () => {
      // Behavior contract: `if (opts.delay)` treats the string '0' as
      // truthy (non-empty string), so `--delay 0` IS forwarded as
      // `delay_seconds: 0`. Pin this so a future refactor to
      // `opts.delay !== undefined` is intentional.
      const result = buildSendRequest('m', { delay: '0' });
      expect(result).toEqual({ message_body: 'm', delay_seconds: 0 });
    });

    it('drops empty-string group-id under the current truthy-only guard', () => {
      const result = buildSendRequest('m', { groupId: '' });
      expect(result).toEqual({ message_body: 'm' });
      expect('message_group_id' in result).toBe(false);
    });

    it('drops empty-string dedup-id under the current truthy-only guard', () => {
      const result = buildSendRequest('m', { dedupId: '' });
      expect(result).toEqual({ message_body: 'm' });
      expect('message_deduplication_id' in result).toBe(false);
    });

    it('does not leak unset opts into the request body', () => {
      const result = buildSendRequest('m', { delay: '1' });
      expect('message_group_id' in result).toBe(false);
      expect('message_deduplication_id' in result).toBe(false);
    });
  });

  describe('buildReceiveQuery', () => {
    it('returns empty string for empty opts', () => {
      expect(buildReceiveQuery({})).toBe('');
    });

    it('maps --max-messages to maxMessages', () => {
      expect(buildReceiveQuery({ maxMessages: '5' })).toBe('maxMessages=5');
    });

    it('maps --visibility-timeout to visibilityTimeout', () => {
      expect(buildReceiveQuery({ visibilityTimeout: '30' })).toBe(
        'visibilityTimeout=30',
      );
    });

    it('maps --wait-time to waitTimeSeconds (not waitTime)', () => {
      expect(buildReceiveQuery({ waitTime: '20' })).toBe('waitTimeSeconds=20');
    });

    it('combines all opts into a single query string', () => {
      const opts: ReceiveOpts = {
        maxMessages: '5',
        visibilityTimeout: '30',
        waitTime: '20',
      };
      const result = buildReceiveQuery(opts);
      // URLSearchParams insertion order is stable: maxMessages first, then
      // visibilityTimeout, then waitTimeSeconds (matches helper insertion).
      expect(result).toBe(
        'maxMessages=5&visibilityTimeout=30&waitTimeSeconds=20',
      );
    });

    it('preserves --max-messages "0" (string "0" is truthy in JS)', () => {
      // Behavior contract: `if (opts.maxMessages)` treats the string '0'
      // as truthy (non-empty string), so the query parameter IS emitted.
      expect(buildReceiveQuery({ maxMessages: '0' })).toBe('maxMessages=0');
    });

    it('drops empty-string opts under the current truthy-only guard', () => {
      expect(
        buildReceiveQuery({ maxMessages: '', visibilityTimeout: '', waitTime: '' }),
      ).toBe('');
    });

    it('URL-encodes special characters via URLSearchParams', () => {
      const result = buildReceiveQuery({ maxMessages: '1&2' });
      // URLSearchParams encodes & as %26 and = as %3D
      expect(result).toContain('1%262');
      expect(result).not.toContain('1&2=');
    });

    it('emits only the keys whose opts are set', () => {
      const result = buildReceiveQuery({ visibilityTimeout: '30' });
      expect(result).toBe('visibilityTimeout=30');
      expect(result).not.toContain('maxMessages');
      expect(result).not.toContain('waitTimeSeconds');
    });
  });
});

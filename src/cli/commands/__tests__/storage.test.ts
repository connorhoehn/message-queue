import { encodePosition, formatCleanupReport, parsePosition, parseRowLimit } from '../storage.js';

const queue = { name: 'orders', generation: 'g1', rows: 3 };

describe('storage CLI helpers', () => {
  it('reads back the position it prints', () => {
    const position = { pk: 'v2#queue#orders#g1', sk: '\u{10FFFF}' };
    expect(parsePosition(encodePosition(position))).toEqual(position);
  });

  it.each(['', 'nonsense', Buffer.from('["only-pk"]').toString('base64url')])('refuses position %p', (value) => {
    expect(() => parsePosition(value)).toThrow('earlier run printed');
  });

  it.each(['0', '-1', '1.5', 'x', ''])('refuses row limit %p', (value) => {
    expect(() => parseRowLimit(value)).toThrow('whole number');
  });

  it('says a dry run changed nothing and how to apply it', () => {
    const text = formatCleanupReport({ queues: [queue], read: 9, unrecognised: 0 }, false).join('\n');
    expect(text).toContain('Would remove 3 rows of 1 deleted queues; read 9 rows.');
    expect(text).toContain('--apply');
    expect(text).not.toContain('--from');
  });

  it('reports what was left and where to continue', () => {
    const next = { pk: 'p', sk: 's' };
    const text = formatCleanupReport({ queues: [queue], read: 9, unrecognised: 2, next }, true).join('\n');
    expect(text).toContain('Removed 3 rows');
    expect(text).toContain('Left 2 rows');
    expect(text).toContain(`--from ${encodePosition(next)}`);
  });
});

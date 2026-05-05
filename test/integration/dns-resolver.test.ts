// Integration tests for DNSResolver service

import { resolveSeedNodes } from '../../src/services/DNSResolver.js';

describe('DNSResolver Integration', () => {
  it('should return empty array when no seed nodes provided', async () => {
    const result = await resolveSeedNodes([]);
    expect(result).toEqual([]);
  });

  it('should handle invalid seed node formats gracefully', async () => {
    const result = await resolveSeedNodes(
      [
        'invalid-no-port',
        'also::invalid:9090',
        '',
      ],
      {
        maxRetries: 0,
        initialDelayMs: 10,
      }
    );

    // All invalid, should return empty
    expect(result).toEqual([]);
  });

  it('should return empty array for non-resolvable hosts (real DNS failure)', async () => {
    const result = await resolveSeedNodes(
      ['definitely-not-a-real-host-12345.invalid:9090'],
      {
        maxRetries: 1,
        initialDelayMs: 10,
        maxDelayMs: 20,
      }
    );

    expect(result).toEqual([]);
  }, 10000); // Allow time for retries

  it('should resolve localhost successfully', async () => {
    const result = await resolveSeedNodes(['localhost:9090'], {
      maxRetries: 2,
      initialDelayMs: 10,
    });

    // localhost should resolve to 127.0.0.1
    expect(result).toEqual(['localhost:9090']);
  });

  it('should handle mix of valid and invalid hosts', async () => {
    const result = await resolveSeedNodes(
      [
        'localhost:9090',
        'invalid-host-xyz-12345.invalid:8080',
        'invalid-format',
      ],
      {
        maxRetries: 0,
        initialDelayMs: 10,
      }
    );

    // Only localhost should resolve
    expect(result).toEqual(['localhost:9090']);
  }, 5000);
});

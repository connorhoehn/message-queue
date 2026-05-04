// Unit tests for DNSResolver service

import { getPrimarySeed } from '../../src/services/DNSResolver.js';

describe('DNSResolver', () => {
  describe('getPrimarySeed', () => {
    it('should return null for empty seed list', () => {
      expect(getPrimarySeed([])).toBeNull();
    });

    it('should prioritize pod-0 when present', () => {
      const seeds = [
        'mq-1.mq-headless:9090',
        'mq-2.mq-headless:9090',
        'mq-0.mq-headless:9090',
        'mq-3.mq-headless:9090',
      ];

      expect(getPrimarySeed(seeds)).toBe('mq-0.mq-headless:9090');
    });

    it('should return first seed when no pod-0 present', () => {
      const seeds = [
        'mq-1.mq-headless:9090',
        'mq-2.mq-headless:9090',
        'mq-3.mq-headless:9090',
      ];

      expect(getPrimarySeed(seeds)).toBe('mq-1.mq-headless:9090');
    });

    it('should detect pod-0 pattern correctly', () => {
      // Various pod-0 naming patterns
      expect(
        getPrimarySeed([
          'other-service-1:9090',
          'message-queue-0.svc.cluster.local:9090',
        ])
      ).toBe('message-queue-0.svc.cluster.local:9090');

      expect(
        getPrimarySeed([
          'prefix-10.domain:9090',
          'prefix-0.domain:9090', // This should match
        ])
      ).toBe('prefix-0.domain:9090');
    });

    it('should not match pod-10 or pod-20 as pod-0', () => {
      const seeds = ['mq-10.mq-headless:9090', 'mq-20.mq-headless:9090'];

      // No pod-0, so should return first
      expect(getPrimarySeed(seeds)).toBe('mq-10.mq-headless:9090');
    });

    it('should handle service names with various pod-0 patterns', () => {
      // Test edge cases for the /-0\./ regex
      expect(getPrimarySeed(['svc-0.domain:9090'])).toBe('svc-0.domain:9090');
      // svc0 doesn't match the /-0\./ pattern (no dash before 0), so first is returned
      expect(getPrimarySeed(['svc0.domain:9090', 'svc-1.domain:9090'])).toBe('svc0.domain:9090');
      // pod-01 doesn't match (not -0.), but pod-0 does
      expect(getPrimarySeed(['pod-01.domain:9090', 'pod-0.domain:9090'])).toBe('pod-0.domain:9090');
    });
  });
});

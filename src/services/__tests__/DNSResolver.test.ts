// Unit tests for DNSResolver

import { getPrimarySeed } from '../DNSResolver.js';

describe('DNSResolver', () => {
  describe('getPrimarySeed', () => {
    test('should return pod-0 when present', () => {
      const seedNodes = [
        'mq-message-queue-1.mq-message-queue-headless:9090',
        'mq-message-queue-0.mq-message-queue-headless:9090',
        'mq-message-queue-2.mq-message-queue-headless:9090',
      ];

      const primary = getPrimarySeed(seedNodes);
      expect(primary).toBe('mq-message-queue-0.mq-message-queue-headless:9090');
    });

    test('should return first seed when pod-0 not present', () => {
      const seedNodes = [
        'mq-message-queue-1.mq-message-queue-headless:9090',
        'mq-message-queue-2.mq-message-queue-headless:9090',
      ];

      const primary = getPrimarySeed(seedNodes);
      expect(primary).toBe('mq-message-queue-1.mq-message-queue-headless:9090');
    });

    test('should return null for empty array', () => {
      const primary = getPrimarySeed([]);
      expect(primary).toBeNull();
    });

    test('should match pod-0 pattern correctly', () => {
      const seedNodes = [
        'service-0.namespace.svc.cluster.local:9090',
        'service-1.namespace.svc.cluster.local:9090',
      ];

      const primary = getPrimarySeed(seedNodes);
      expect(primary).toBe('service-0.namespace.svc.cluster.local:9090');
    });
  });
});

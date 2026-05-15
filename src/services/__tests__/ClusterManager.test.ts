// Unit tests for ClusterManager

import { jest } from '@jest/globals';
import type { ClusterConfig } from '../../config.js';

// ---------------------------------------------------------------------------
// Inline mock for distributed-core — must be declared before the module import
// that uses it.  We capture the args passed to Cluster.create() so tests can
// assert on the pubsub config without spinning up real network resources.
// ---------------------------------------------------------------------------

const mockClusterInstance = {
  start: jest.fn<() => Promise<void>>().mockResolvedValue(undefined),
  stop: jest.fn<() => Promise<void>>().mockResolvedValue(undefined),
};

const mockClusterCreate = jest.fn<(cfg: unknown) => Promise<typeof mockClusterInstance>>();
mockClusterCreate.mockResolvedValue(mockClusterInstance);

jest.unstable_mockModule('distributed-core', () => ({
  Cluster: { create: mockClusterCreate },
  HashPlacement: jest.fn().mockImplementation(() => ({})),
}));

// Stub out DNSResolver so start() doesn't do real DNS lookups.
jest.unstable_mockModule('../../services/DNSResolver.js', () => ({
  resolveSeedNodes: jest.fn<() => Promise<string[]>>().mockResolvedValue(['seed-1:9090']),
  getPrimarySeed: jest.fn<(seeds: string[]) => string | null>().mockReturnValue('seed-1:9090'),
}));

// Dynamic import AFTER mocks are wired (required for ESM mock interop).
const { ClusterManager } = await import('../ClusterManager.js');

// ---------------------------------------------------------------------------

describe('ClusterManager', () => {
  let clusterManager: InstanceType<typeof ClusterManager>;
  const baseConfig: ClusterConfig = {
    nodeId: 'test-node-1',
    seedNodes: ['seed-1:9090', 'seed-2:9090'],
    clusterBasePort: 9090,
    clusterTransport: 'tcp',
    replicationFactor: 3,
    enabled: true,
  };

  beforeEach(() => {
    mockClusterCreate.mockClear();
    mockClusterInstance.start.mockClear();
    mockClusterInstance.stop.mockClear();
  });

  describe('initialization', () => {
    test('should create ClusterManager with config', () => {
      clusterManager = new ClusterManager(baseConfig);
      expect(clusterManager).toBeDefined();
      expect(clusterManager.isReady()).toBe(false);
      expect(clusterManager.getCluster()).toBe(null);
    });
  });

  describe('stop', () => {
    test('should handle stop when not started', async () => {
      clusterManager = new ClusterManager(baseConfig);

      // Should not throw
      await expect(clusterManager.stop()).resolves.not.toThrow();
      expect(clusterManager.isReady()).toBe(false);
    });
  });

  describe('getCluster', () => {
    test('should return null before start', () => {
      clusterManager = new ClusterManager(baseConfig);
      expect(clusterManager.getCluster()).toBe(null);
    });
  });

  describe('isReady', () => {
    test('should return false before start', () => {
      clusterManager = new ClusterManager(baseConfig);
      expect(clusterManager.isReady()).toBe(false);
    });
  });

  // ---------------------------------------------------------------------------
  // pubsub backend selection
  // ---------------------------------------------------------------------------

  describe('pubsub backend selection', () => {
    test('uses memory pubsub when redisUrl is not set', async () => {
      const config: ClusterConfig = { ...baseConfig, redisUrl: undefined };
      clusterManager = new ClusterManager(config);
      await clusterManager.start();

      expect(mockClusterCreate).toHaveBeenCalledTimes(1);
      const callArg = mockClusterCreate.mock.calls[0]![0] as Record<string, unknown>;
      expect(callArg['pubsub']).toEqual({ type: 'memory' });
    });

    test('uses redis pubsub when redisUrl is set', async () => {
      const config: ClusterConfig = {
        ...baseConfig,
        redisUrl: 'redis://localhost:6379',
      };
      clusterManager = new ClusterManager(config);
      await clusterManager.start();

      expect(mockClusterCreate).toHaveBeenCalledTimes(1);
      const callArg = mockClusterCreate.mock.calls[0]![0] as Record<string, unknown>;
      expect(callArg['pubsub']).toEqual({ type: 'redis', url: 'redis://localhost:6379' });
    });

    test('memory pubsub is the default (no REDIS_URL env in config)', async () => {
      // Sanity-check: baseConfig has no redisUrl, so pubsub must be memory.
      clusterManager = new ClusterManager(baseConfig);
      await clusterManager.start();

      const callArg = mockClusterCreate.mock.calls[0]![0] as Record<string, unknown>;
      const pubsub = callArg['pubsub'] as { type: string };
      expect(pubsub.type).toBe('memory');
    });
  });
});

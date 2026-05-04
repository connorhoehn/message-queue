// Unit tests for ClusterManager

import { ClusterManager } from '../ClusterManager.js';
import type { ClusterConfig } from '../../config.js';

describe('ClusterManager', () => {
  let clusterManager: ClusterManager;
  const mockConfig: ClusterConfig = {
    nodeId: 'test-node-1',
    seedNodes: ['seed-1:9090', 'seed-2:9090'],
    clusterBasePort: 9090,
    clusterTransport: 'tcp',
    raftDataDir: '/tmp/test-raft',
    raftSnapshotThreshold: 1000,
    replicationFactor: 3,
    enabled: true,
  };

  describe('initialization', () => {
    test('should create ClusterManager with config', () => {
      clusterManager = new ClusterManager(mockConfig);
      expect(clusterManager).toBeDefined();
      expect(clusterManager.isReady()).toBe(false);
      expect(clusterManager.getCluster()).toBe(null);
    });
  });

  describe('stop', () => {
    test('should handle stop when not started', async () => {
      clusterManager = new ClusterManager(mockConfig);

      // Should not throw
      await expect(clusterManager.stop()).resolves.not.toThrow();
      expect(clusterManager.isReady()).toBe(false);
    });
  });

  describe('getCluster', () => {
    test('should return null before start', () => {
      clusterManager = new ClusterManager(mockConfig);
      expect(clusterManager.getCluster()).toBe(null);
    });
  });

  describe('isReady', () => {
    test('should return false before start', () => {
      clusterManager = new ClusterManager(mockConfig);
      expect(clusterManager.isReady()).toBe(false);
    });
  });

  // Note: Full integration tests with actual Cluster.create() are skipped
  // because mocking distributed-core in ESM is complex. These tests verify
  // the ClusterManager API surface. Integration testing happens in E2E tests.
});

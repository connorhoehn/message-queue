// Unit tests for ClusterManager service

import { ClusterManager, initClusterManager, getClusterManager } from '../../src/services/ClusterManager.js';
import type { ClusterConfig } from '../../src/config.js';

describe('ClusterManager', () => {
  // Use unique port for each test to avoid EADDRINUSE
  let portCounter = 19000;
  const getUniquePort = () => portCounter++;

  const createMockConfig = (): ClusterConfig => ({
    nodeId: `test-node-${Math.random().toString(36).substr(2, 9)}`,
    seedNodes: [],
    clusterBasePort: getUniquePort(),
    clusterTransport: 'tcp',
    raftDataDir: `/tmp/test-raft-${Math.random().toString(36).substr(2, 9)}`,
    raftSnapshotThreshold: 1000,
    replicationFactor: 3,
    enabled: true,
  });

  describe('constructor', () => {
    it('should store config and start in not-ready state', () => {
      const manager = new ClusterManager(createMockConfig());
      expect(manager).toBeDefined();
      expect(manager.isReady()).toBe(false);
      expect(manager.getCluster()).toBeNull();
    });
  });

  describe('isReady()', () => {
    it('should return false before start', () => {
      const manager = new ClusterManager(createMockConfig());
      expect(manager.isReady()).toBe(false);
    });

    it('should return true after successful start', async () => {
      const manager = new ClusterManager(createMockConfig());
      await manager.start();
      expect(manager.isReady()).toBe(true);
      await manager.stop();
    }, 15000);

    it('should return false after stop', async () => {
      const manager = new ClusterManager(createMockConfig());
      await manager.start();
      await manager.stop();
      expect(manager.isReady()).toBe(false);
    }, 15000);
  });

  describe('getCluster()', () => {
    it('should return null before start', () => {
      const manager = new ClusterManager(createMockConfig());
      expect(manager.getCluster()).toBeNull();
    });

    it('should return cluster instance after start', async () => {
      const manager = new ClusterManager(createMockConfig());
      await manager.start();
      expect(manager.getCluster()).not.toBeNull();
      expect(manager.getCluster()).toHaveProperty('start');
      expect(manager.getCluster()).toHaveProperty('stop');
      await manager.stop();
    }, 15000);

    it('should return null after stop', async () => {
      const manager = new ClusterManager(createMockConfig());
      await manager.start();
      await manager.stop();
      expect(manager.getCluster()).toBeNull();
    }, 15000);
  });

  describe('start()', () => {
    it('should start successfully with empty seed nodes (single-node mode)', async () => {
      const manager = new ClusterManager(createMockConfig());
      await expect(manager.start()).resolves.not.toThrow();
      expect(manager.isReady()).toBe(true);
      await manager.stop();
    }, 15000);

    it('should start successfully with TCP transport', async () => {
      const tcpConfig = { ...createMockConfig(), clusterTransport: 'tcp' as const };
      const manager = new ClusterManager(tcpConfig);
      await expect(manager.start()).resolves.not.toThrow();
      expect(manager.isReady()).toBe(true);
      await manager.stop();
    }, 15000);

    it('should start successfully with WebSocket transport', async () => {
      const wsConfig = { ...createMockConfig(), clusterTransport: 'ws' as const };
      const manager = new ClusterManager(wsConfig);
      await expect(manager.start()).resolves.not.toThrow();
      expect(manager.isReady()).toBe(true);
      await manager.stop();
    }, 15000);

    it('should reject with error when seed nodes cannot be resolved', async () => {
      const unreachableConfig = {
        ...createMockConfig(),
        seedNodes: ['unreachable-host-12345:9090'],
      };
      const manager = new ClusterManager(unreachableConfig);
      await expect(manager.start()).rejects.toThrow('Failed to resolve any seed nodes');
      expect(manager.isReady()).toBe(false);
    }, 30000); // Increased timeout for DNS retries
  });

  describe('stop()', () => {
    it('should stop gracefully after start', async () => {
      const manager = new ClusterManager(createMockConfig());
      await manager.start();
      await expect(manager.stop()).resolves.not.toThrow();
      expect(manager.isReady()).toBe(false);
      expect(manager.getCluster()).toBeNull();
    }, 15000);

    it('should be no-op when cluster not initialized', async () => {
      const manager = new ClusterManager(createMockConfig());
      await expect(manager.stop()).resolves.not.toThrow();
      expect(manager.isReady()).toBe(false);
    });

    it('should handle multiple stop calls gracefully', async () => {
      const manager = new ClusterManager(createMockConfig());
      await manager.start();
      await manager.stop();
      await expect(manager.stop()).resolves.not.toThrow();
      expect(manager.isReady()).toBe(false);
    }, 15000);
  });

  describe('Singleton helpers', () => {
    // Note: These tests may interfere with each other due to module-level singleton state
    // In production code, tests should use separate test files or reset mechanisms

    it('initClusterManager should create new instance', () => {
      const manager = initClusterManager(createMockConfig());
      expect(manager).toBeInstanceOf(ClusterManager);
    });

    it('getClusterManager should return instance after init', () => {
      const manager = initClusterManager(createMockConfig());
      expect(getClusterManager()).toBe(manager);
    });

    it('initClusterManager should warn and return existing instance on second call', () => {
      // First call creates instance
      const manager1 = initClusterManager(createMockConfig());
      // Second call with different config should return same instance and warn
      const manager2 = initClusterManager({ ...createMockConfig(), nodeId: 'different-node' });
      expect(manager2).toBe(manager1);
    });
  });
});

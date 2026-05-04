// Unit tests for CrossDCReplicationService

import { CrossDCReplicationService } from '../CrossDCReplication.js';
import type { ReplicationConfig } from '../CrossDCReplication.js';

describe('CrossDCReplicationService', () => {
  let service: CrossDCReplicationService;
  const mockConfig: ReplicationConfig = {
    sourceClusterId: 'us-west-1',
    targetClusterId: 'us-east-1',
    policy: 'async',
    replicationQueues: ['queue-1', 'queue-2'],
  };

  beforeEach(() => {
    service = new CrossDCReplicationService();
  });

  describe('initialization', () => {
    test('should initialize with correct config', async () => {
      await service.initialize(mockConfig);

      const status = service.getReplicationStatus();
      expect(status.sourceCluster).toBe('us-west-1');
      expect(status.targetCluster).toBe('us-east-1');
      expect(status.policy).toBe('async');
      expect(status.queues).toEqual(['queue-1', 'queue-2']);
      expect(status.active).toBe(false);
    });

    test('should not be active until started', async () => {
      await service.initialize(mockConfig);

      const status = service.getReplicationStatus();
      expect(status.active).toBe(false);
    });
  });

  describe('startReplication', () => {
    test('should start replication after initialization', async () => {
      await service.initialize(mockConfig);
      await service.startReplication();

      const status = service.getReplicationStatus();
      expect(status.active).toBe(true);
    });

    test('should throw error when starting without initialization', async () => {
      await expect(service.startReplication()).rejects.toThrow('Replication not initialized');
    });
  });

  describe('stopReplication', () => {
    test('should stop replication and null the replicator', async () => {
      await service.initialize(mockConfig);
      await service.stopReplication();

      const status = service.getReplicationStatus();
      expect(status.active).toBe(false);
    });

    test('should handle stop when not initialized', async () => {
      // Should not throw
      await expect(service.stopReplication()).resolves.not.toThrow();
    });
  });

  describe('getReplicationStatus', () => {
    test('should return inactive status before initialization', () => {
      const status = service.getReplicationStatus();

      expect(status.active).toBe(false);
      expect(status.sourceCluster).toBe(null);
      expect(status.targetCluster).toBe(null);
      expect(status.policy).toBe(null);
      expect(status.queues).toEqual([]);
    });

    test('should return correct status after initialization and start', async () => {
      await service.initialize(mockConfig);
      await service.startReplication();

      const status = service.getReplicationStatus();

      expect(status.active).toBe(true);
      expect(status.sourceCluster).toBe('us-west-1');
      expect(status.targetCluster).toBe('us-east-1');
      expect(status.policy).toBe('async');
      expect(status.queues).toEqual(['queue-1', 'queue-2']);
    });

    test('should return inactive after stop', async () => {
      await service.initialize(mockConfig);
      await service.stopReplication();

      const status = service.getReplicationStatus();

      expect(status.active).toBe(false);
      expect(status.sourceCluster).toBe('us-west-1'); // Config persists
      expect(status.targetCluster).toBe('us-east-1');
    });
  });

  describe('idempotency', () => {
    test('should handle double-start idempotently', async () => {
      await service.initialize(mockConfig);
      await service.startReplication();
      await service.startReplication(); // Second start

      const status = service.getReplicationStatus();
      expect(status.active).toBe(true);
    });

    test('should handle multiple stops idempotently', async () => {
      await service.initialize(mockConfig);
      await service.stopReplication();
      await service.stopReplication(); // Second stop

      const status = service.getReplicationStatus();
      expect(status.active).toBe(false);
    });
  });
});

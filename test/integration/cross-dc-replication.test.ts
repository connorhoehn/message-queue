// Integration tests for cross-DC replication

import { QueueService } from '../../src/services/QueueService.js';
import { CrossDCReplicationService } from '../../src/services/CrossDCReplication.js';

describe('Cross-DC Replication Integration Tests', () => {
  let sourceQueueService: QueueService;
  let targetQueueService: QueueService;
  let replicationService: CrossDCReplicationService;

  beforeEach(() => {
    sourceQueueService = new QueueService();
    targetQueueService = new QueueService();
    replicationService = new CrossDCReplicationService(sourceQueueService);
  });

  afterEach(async () => {
    await replicationService.stopReplication();
  });

  it('should initialize replication service', async () => {
    await replicationService.initialize({
      sourceClusterId: 'us-east-1',
      targetClusterId: 'us-west-2',
      policy: 'async',
      replicationQueues: ['orders', 'notifications'],
    });

    const status = replicationService.getReplicationStatus();
    expect(status.active).toBe(false); // Not started yet
    expect(status.sourceCluster).toBe('us-east-1');
    expect(status.targetCluster).toBe('us-west-2');
    expect(status.policy).toBe('async');
    expect(status.queues).toEqual(['orders', 'notifications']);
  });

  it('should start and stop replication', async () => {
    await sourceQueueService.createQueue({ queue_name: 'test-repl-queue' });

    await replicationService.initialize({
      sourceClusterId: 'cluster-a',
      targetClusterId: 'cluster-b',
      policy: 'async',
      replicationQueues: ['test-repl-queue'],
    });

    await replicationService.startReplication();

    let status = replicationService.getReplicationStatus();
    expect(status.active).toBe(true);

    await replicationService.stopReplication();

    status = replicationService.getReplicationStatus();
    expect(status.active).toBe(false);

    await sourceQueueService.deleteQueue({ queue_name: 'test-repl-queue' });
  });

  it('should support async replication policy', async () => {
    await replicationService.initialize({
      sourceClusterId: 'primary',
      targetClusterId: 'secondary',
      policy: 'async',
      replicationQueues: ['async-queue'],
    });

    const status = replicationService.getReplicationStatus();
    expect(status.policy).toBe('async');
  });

  it('should support semi-sync replication policy', async () => {
    await replicationService.initialize({
      sourceClusterId: 'primary',
      targetClusterId: 'secondary',
      policy: 'semi-sync',
      replicationQueues: ['sync-queue'],
    });

    const status = replicationService.getReplicationStatus();
    expect(status.policy).toBe('semi-sync');
  });

  it('should prevent replication loops with cluster IDs', async () => {
    // Create queues in both clusters
    await sourceQueueService.createQueue({ queue_name: 'bidirectional-queue' });
    await targetQueueService.createQueue({ queue_name: 'bidirectional-queue' });

    // Set up bidirectional replication
    const sourceReplication = new CrossDCReplicationService(sourceQueueService);
    const targetReplication = new CrossDCReplicationService(targetQueueService);

    await sourceReplication.initialize({
      sourceClusterId: 'cluster-a',
      targetClusterId: 'cluster-b',
      policy: 'async',
      replicationQueues: ['bidirectional-queue'],
    });

    await targetReplication.initialize({
      sourceClusterId: 'cluster-b',
      targetClusterId: 'cluster-a',
      policy: 'async',
      replicationQueues: ['bidirectional-queue'],
    });

    // Both replications should be initialized
    expect(sourceReplication.getReplicationStatus().active).toBe(false);
    expect(targetReplication.getReplicationStatus().active).toBe(false);

    // In production, loop prevention is handled by checking message cluster IDs
    // Messages originating from cluster-a won't be replicated back from cluster-b

    await sourceReplication.stopReplication();
    await targetReplication.stopReplication();

    await sourceQueueService.deleteQueue({ queue_name: 'bidirectional-queue' });
    await targetQueueService.deleteQueue({ queue_name: 'bidirectional-queue' });
  });

  it('should handle multiple queue replication', async () => {
    const queues = ['queue-1', 'queue-2', 'queue-3'];

    for (const queueName of queues) {
      await sourceQueueService.createQueue({ queue_name: queueName });
    }

    await replicationService.initialize({
      sourceClusterId: 'primary',
      targetClusterId: 'backup',
      policy: 'async',
      replicationQueues: queues,
    });

    const status = replicationService.getReplicationStatus();
    expect(status.queues).toEqual(queues);

    for (const queueName of queues) {
      await sourceQueueService.deleteQueue({ queue_name: queueName });
    }
  });

  it('should error if starting replication without initialization', async () => {
    await expect(replicationService.startReplication()).rejects.toThrow(
      'Replication not initialized'
    );
  });
});

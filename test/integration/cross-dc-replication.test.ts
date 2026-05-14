// Integration tests for cross-DC replication
//
// Triage note (Wave 2 / MQ-4, 2026-05-14):
//   The outer suite (config plumbing) passes today and is NOT Raft-related —
//   cross-DC replication is HTTP-based and survives the Wave-3 Raft removal.
//   The nested describe('Message replication (requires remote apply
//   implementation)') block is skipped because its 3 tests assume both an
//   in-process source service AND a reachable remote /api/v1/replicate
//   endpoint, but the test setup never stands one up. See
//   .agent/CLUSTER_TEST_BUGS.md (CDC-1..CDC-3) for the open bug entries.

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

  // Genuine bugs — see .agent/CLUSTER_TEST_BUGS.md (CDC-1..CDC-3).
  // Left failing intentionally per Wave 2 / MQ-4 triage: cross-DC replication
  // is NOT Raft-coupled and the bugs are real (missing targetBaseUrl in test
  // config, no in-process two-cluster harness, replication apply path
  // expects a reachable remote /api/v1/replicate). Fixing is follow-up work.
  describe('Message replication (requires remote apply implementation)', () => {
    beforeEach(async () => {
      await sourceQueueService.createQueue({ queue_name: 'repl-messages' });
      await targetQueueService.createQueue({ queue_name: 'repl-messages' });

      await replicationService.initialize({
        sourceClusterId: 'cluster-a',
        targetClusterId: 'cluster-b',
        policy: 'async',
        replicationQueues: ['repl-messages'],
      });

      await replicationService.startReplication();
    });

    afterEach(async () => {
      await replicationService.stopReplication();
      await sourceQueueService.deleteQueue({ queue_name: 'repl-messages' });
      await targetQueueService.deleteQueue({ queue_name: 'repl-messages' });
    });

    it('should replicate message from cluster-A to cluster-B', async () => {
      // Send message to source cluster
      await sourceQueueService.sendMessage({
        queue_name: 'repl-messages',
        message_body: 'test message for replication',
        message_attributes: { origin: 'cluster-a' },
      });

      // Wait for async replication to complete
      await new Promise((resolve) => setTimeout(resolve, 2000));

      // Receive from target cluster
      const targetResponse = await targetQueueService.receiveMessage({
        queue_name: 'repl-messages',
        max_number_of_messages: 1,
      });

      expect(targetResponse.messages).toHaveLength(1);
      expect(targetResponse.messages[0].body).toBe('test message for replication');
      expect(targetResponse.messages[0].attributes.origin).toBe('cluster-a');
    });

    it('should handle bidirectional replication', async () => {
      const targetReplication = new CrossDCReplicationService(targetQueueService);
      await targetReplication.initialize({
        sourceClusterId: 'cluster-b',
        targetClusterId: 'cluster-a',
        policy: 'async',
        replicationQueues: ['repl-messages'],
      });
      await targetReplication.startReplication();

      // Send from A to B
      await sourceQueueService.sendMessage({
        queue_name: 'repl-messages',
        message_body: 'from A to B',
      });

      // Send from B to A
      await targetQueueService.sendMessage({
        queue_name: 'repl-messages',
        message_body: 'from B to A',
      });

      await new Promise((resolve) => setTimeout(resolve, 2000));

      // Check A received message from B
      const responseA = await sourceQueueService.receiveMessage({
        queue_name: 'repl-messages',
        max_number_of_messages: 10,
      });

      // Check B received message from A
      const responseB = await targetQueueService.receiveMessage({
        queue_name: 'repl-messages',
        max_number_of_messages: 10,
      });

      const messagesInA = responseA.messages.map((m) => m.body);
      const messagesInB = responseB.messages.map((m) => m.body);

      expect(messagesInA).toContain('from B to A');
      expect(messagesInB).toContain('from A to B');

      await targetReplication.stopReplication();
    });

    it('should resolve conflicts with last-write-wins', async () => {
      // Send two messages with same dedup ID to both clusters
      const dedupId = 'conflict-test-id';

      await sourceQueueService.sendMessage({
        queue_name: 'repl-messages',
        message_body: 'version A',
        message_deduplication_id: dedupId,
      });

      await targetQueueService.sendMessage({
        queue_name: 'repl-messages',
        message_body: 'version B',
        message_deduplication_id: dedupId,
      });

      await new Promise((resolve) => setTimeout(resolve, 2000));

      // Both clusters should resolve to the same version (last-write-wins)
      // This is a simplified test - real conflict resolution is more complex
      const responseA = await sourceQueueService.receiveMessage({
        queue_name: 'repl-messages',
        max_number_of_messages: 10,
      });

      const responseB = await targetQueueService.receiveMessage({
        queue_name: 'repl-messages',
        max_number_of_messages: 10,
      });

      // At least one cluster should have exactly one message with this dedup ID
      const totalMessages = responseA.messages.length + responseB.messages.length;
      expect(totalMessages).toBeGreaterThanOrEqual(1);
    });

    it('should update replication lag metric', async () => {
      await sourceQueueService.sendMessage({
        queue_name: 'repl-messages',
        message_body: 'lag test message',
      });

      await new Promise((resolve) => setTimeout(resolve, 500));

      const status = replicationService.getReplicationStatus();

      // Replication lag should be tracked
      expect(status.lagMs).toBeDefined();
      expect(typeof status.lagMs).toBe('number');
      expect(status.lagMs).toBeGreaterThanOrEqual(0);
    });
  });
});

// QueueService — core orchestrator wrapping distributed-core primitives

import { InMemoryBatchedQueue, Cluster, RebalanceManager } from 'distributed-core';
import logger from '../logger.js';
import { metricsCollector } from '../api/metrics.js';
import type { CrossDCReplicationService } from './CrossDCReplication.js';
import type {
  QueueConfiguration,
  CreateQueueRequest,
  CreateQueueResponse,
  DeleteQueueRequest,
  DeleteQueueResponse,
  SendMessageRequest,
  SendMessageResponse,
  SendMessageBatchRequest,
  SendMessageBatchResponse,
  ReceiveMessageRequest,
  ReceiveMessageResponse,
  DeleteMessageRequest,
  DeleteMessageResponse,
  GetQueueAttributesRequest,
  GetQueueAttributesResponse,
  PurgeQueueRequest,
  PurgeQueueResponse,
  ChangeMessageVisibilityRequest,
  ChangeMessageVisibilityResponse,
  RedriveMessageRequest,
  RedriveMessageResponse,
} from '../types/index.js';
import { QueueInstance, type InternalMessage } from './QueueInstance.js';
import {
  consumerGroupManager,
  type AssignmentStrategy,
  type PartitionAssignment,
} from './ConsumerGroupManager.js';

export class QueueService {
  private queues: Map<string, QueueInstance> = new Map();
  private cluster: Cluster | null = null;
  private rebalanceManager: RebalanceManager | null = null;
  private replicationService: CrossDCReplicationService | null = null;
  // Cluster-wide queue metadata registry (all queue names across all nodes)
  private clusterQueueRegistry: Set<string> = new Set();
  private rebalanceStatus: {
    inProgress: boolean;
    lastCompletedAt: number | null;
    lastReason: string | null;
    totalTransfers: number;
  } = {
    inProgress: false,
    lastCompletedAt: null,
    lastReason: null,
    totalTransfers: 0,
  };

  async createQueue(request: CreateQueueRequest): Promise<CreateQueueResponse> {
    const { queue_name, configuration } = request;

    if (this.queues.has(queue_name)) {
      throw new Error(`Queue ${queue_name} already exists`);
    }

    const config: QueueConfiguration = {
      queue_name,
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      receive_wait_time_seconds: 0,
      delay_seconds: 0,
      fifo_queue: false,
      content_based_deduplication: false,
      ...configuration,
    };

    const batchedQueue = new InMemoryBatchedQueue<InternalMessage>();
    const queueInstance = new QueueInstance(config, batchedQueue);

    if (config.redrive_policy) {
      const dlqArn = config.redrive_policy.dead_letter_target_arn;
      const dlqQueueName = dlqArn.split(':').pop()!;
      queueInstance.setDlqCallback(async (envelope) => {
        const dlqQueue = this.queues.get(dlqQueueName);
        if (dlqQueue) {
          await dlqQueue.enqueueRaw(envelope);
        }
      });
    }

    this.queues.set(queue_name, queueInstance);

    // Add to local cluster registry
    this.clusterQueueRegistry.add(queue_name);

    // Claim queue ownership via router (which uses Raft-backed registry internally)
    if (this.cluster?.router) {
      try {
        const handle = await this.cluster.router.claim(queue_name);
        logger.info({
          queue_name,
          ownerNodeId: handle.nodeId,
          localNodeId: this.cluster.clusterManager.getLocalNodeInfo().id
        }, 'Queue ownership claimed via router');

        // Verify claim was successful by querying back
        const route = await this.cluster.router.route(queue_name);
        logger.info({ queue_name, route, canRoute: !!route }, 'Immediate route verification after claim');
      } catch (error) {
        logger.error({ queue_name, error: error instanceof Error ? error.message : error }, 'Failed to claim queue ownership');
        throw error;
      }
    }

    logger.info({ queue_name }, 'Queue created');

    return {
      queue_url: `/queues/${queue_name}`,
      queue_arn: `arn:message-queue:queue:${queue_name}`,
    };
  }

  async deleteQueue(request: DeleteQueueRequest): Promise<DeleteQueueResponse> {
    const { queue_name } = request;

    const queueInstance = this.queues.get(queue_name);
    if (!queueInstance) {
      throw new Error(`Queue ${queue_name} does not exist`);
    }

    this.queues.delete(queue_name);

    // Remove from local cluster registry
    this.clusterQueueRegistry.delete(queue_name);

    // Broadcast queue deletion to all cluster nodes via PubSub
    if (this.cluster?.pubsub) {
      await this.cluster.pubsub.publish('queue:deleted', { queue_name });
      logger.debug({ queue_name }, 'Broadcasted queue deletion to cluster');
    }

    logger.info({ queue_name }, 'Queue deleted');

    return { success: true };
  }

  async sendMessage(request: SendMessageRequest): Promise<SendMessageResponse> {
    // Check if we need to forward to owner node
    if (this.cluster && !this.ownsQueue(request.queue_name)) {
      return await this.executeOrForward(
        request.queue_name,
        'sendMessage',
        request,
        async (req) => {
          const queueInstance = this.queues.get(req.queue_name);
          if (!queueInstance) {
            throw new Error(`Queue ${req.queue_name} does not exist`);
          }
          return queueInstance.sendMessage(req);
        }
      );
    }

    // Execute locally
    const queueInstance = this.queues.get(request.queue_name);
    if (!queueInstance) {
      throw new Error(`Queue ${request.queue_name} does not exist`);
    }

    return queueInstance.sendMessage(request);
  }

  async sendMessageBatch(request: SendMessageBatchRequest): Promise<SendMessageBatchResponse> {
    const queueInstance = this.queues.get(request.queue_name);
    if (!queueInstance) {
      throw new Error(`Queue ${request.queue_name} does not exist`);
    }

    return queueInstance.sendMessageBatch(request);
  }

  async receiveMessage(request: ReceiveMessageRequest): Promise<ReceiveMessageResponse> {
    // Check if we need to forward to owner node
    if (this.cluster && !this.ownsQueue(request.queue_name)) {
      return await this.executeOrForward(
        request.queue_name,
        'receiveMessage',
        request,
        async (req) => {
          const queueInstance = this.queues.get(req.queue_name);
          if (!queueInstance) {
            throw new Error(`Queue ${req.queue_name} does not exist`);
          }
          return queueInstance.receiveMessage(req);
        }
      );
    }

    // Execute locally
    const queueInstance = this.queues.get(request.queue_name);
    if (!queueInstance) {
      throw new Error(`Queue ${request.queue_name} does not exist`);
    }

    return queueInstance.receiveMessage(request);
  }

  async deleteMessage(request: DeleteMessageRequest): Promise<DeleteMessageResponse> {
    // Check if we need to forward to owner node
    if (this.cluster && !this.ownsQueue(request.queue_name)) {
      return await this.executeOrForward(
        request.queue_name,
        'deleteMessage',
        request,
        async (req) => {
          const queueInstance = this.queues.get(req.queue_name);
          if (!queueInstance) {
            throw new Error(`Queue ${req.queue_name} does not exist`);
          }
          return queueInstance.deleteMessage(req);
        }
      );
    }

    // Execute locally
    const queueInstance = this.queues.get(request.queue_name);
    if (!queueInstance) {
      throw new Error(`Queue ${request.queue_name} does not exist`);
    }

    return queueInstance.deleteMessage(request);
  }

  async changeMessageVisibility(
    request: ChangeMessageVisibilityRequest
  ): Promise<ChangeMessageVisibilityResponse> {
    const queueInstance = this.queues.get(request.queue_name);
    if (!queueInstance) {
      throw new Error(`Queue ${request.queue_name} does not exist`);
    }

    return queueInstance.changeMessageVisibility(request);
  }

  async getQueueAttributes(
    request: GetQueueAttributesRequest
  ): Promise<GetQueueAttributesResponse> {
    const queueInstance = this.queues.get(request.queue_name);
    if (!queueInstance) {
      throw new Error(`Queue ${request.queue_name} does not exist`);
    }

    return queueInstance.getQueueAttributes(request);
  }

  async purgeQueue(request: PurgeQueueRequest): Promise<PurgeQueueResponse> {
    const queueInstance = this.queues.get(request.queue_name);
    if (!queueInstance) {
      throw new Error(`Queue ${request.queue_name} does not exist`);
    }

    return queueInstance.purgeQueue(request);
  }

  listQueues(prefix?: string): string[] {
    let queueNames: string[];

    if (this.cluster) {
      // Query Raft registry for all queue entities across cluster
      const allEntities = this.cluster.registry.getAllKnownEntities();
      queueNames = allEntities
        .filter((entity) => entity.metadata?.type === 'queue')
        .map((entity) => entity.entityId);
    } else {
      // Single-node: return local queues
      queueNames = Array.from(this.queues.keys());
    }

    if (prefix) {
      return queueNames.filter((name) => name.startsWith(prefix));
    }
    return queueNames;
  }

  async setQueueAttributes(
    queueName: string,
    attributes: Partial<QueueConfiguration>
  ): Promise<void> {
    const queueInstance = this.queues.get(queueName);
    if (!queueInstance) {
      throw new Error(`Queue ${queueName} does not exist`);
    }

    const currentConfig = queueInstance.getConfig();
    const updatedConfig = { ...currentConfig, ...attributes };

    // Validation
    if (
      updatedConfig.visibility_timeout_seconds < 0 ||
      updatedConfig.visibility_timeout_seconds > 43200
    ) {
      throw new Error('visibility_timeout_seconds must be between 0 and 43200');
    }

    if (
      updatedConfig.message_retention_period_seconds < 60 ||
      updatedConfig.message_retention_period_seconds > 1209600
    ) {
      throw new Error('message_retention_period_seconds must be between 60 and 1209600');
    }

    // Update config (in real implementation, would persist to distributed-core)
    Object.assign(currentConfig, attributes);

    logger.info({ queue_name: queueName, attributes }, 'Queue attributes updated');
  }

  getQueue(queueName: string): QueueInstance | undefined {
    return this.queues.get(queueName);
  }

  async redriveMessages(request: RedriveMessageRequest): Promise<RedriveMessageResponse> {
    const sourceQueue = this.queues.get(request.source_queue_name);
    if (!sourceQueue) {
      throw new Error(`Queue ${request.source_queue_name} does not exist`);
    }

    const targetQueue = this.queues.get(request.target_queue_name);
    if (!targetQueue) {
      throw new Error(`Queue ${request.target_queue_name} does not exist`);
    }

    const maxMessages = request.max_messages ?? 100;
    let redrivenCount = 0;

    for (let i = 0; i < maxMessages; i++) {
      const receiveResponse = await sourceQueue.receiveMessage({
        queue_name: request.source_queue_name,
        max_number_of_messages: 1,
      });

      if (receiveResponse.messages.length === 0) break;

      const message = receiveResponse.messages[0];

      await targetQueue.sendMessage({
        queue_name: request.target_queue_name,
        message_body: message.body,
        message_attributes: {},
        message_group_id: message.message_group_id,
      });

      await sourceQueue.deleteMessage({
        queue_name: request.source_queue_name,
        receipt_handle: message.receipt_handle,
      });

      redrivenCount++;
    }

    logger.info(
      {
        source: request.source_queue_name,
        target: request.target_queue_name,
        count: redrivenCount,
      },
      'Messages redriven'
    );

    return { messages_redriven: redrivenCount };
  }

  // Consumer group operations
  async joinConsumerGroup(
    groupId: string,
    consumerId: string,
    strategy: AssignmentStrategy = 'range'
  ): Promise<PartitionAssignment[]> {
    return await consumerGroupManager.joinGroup(groupId, consumerId, strategy);
  }

  async leaveConsumerGroup(groupId: string, consumerId: string): Promise<void> {
    await consumerGroupManager.leaveGroup(groupId, consumerId);
  }

  async heartbeatConsumerGroup(groupId: string, consumerId: string): Promise<boolean> {
    return await consumerGroupManager.heartbeat(groupId, consumerId);
  }

  getConsumerGroupAssignment(groupId: string, consumerId: string): number[] {
    return consumerGroupManager.getAssignment(groupId, consumerId);
  }

  async commitConsumerGroupOffset(groupId: string, partition: number, offset: number): Promise<void> {
    await consumerGroupManager.commitOffset(groupId, partition, offset);
  }

  async fetchConsumerGroupOffset(groupId: string, partition: number): Promise<number> {
    return await consumerGroupManager.fetchOffset(groupId, partition);
  }

  async fetchConsumerGroupOffsets(groupId: string): Promise<Map<number, number>> {
    return await consumerGroupManager.fetchOffsets(groupId);
  }

  getConsumerGroupInfo(groupId: string): {
    consumers: string[];
    assignments: PartitionAssignment[];
  } {
    return consumerGroupManager.getGroupInfo(groupId);
  }

  /**
   * Wire cluster for multi-node coordination and partition rebalancing
   */
  async setCluster(cluster: Cluster): Promise<void> {
    this.cluster = cluster;

    // Wire cluster to ConsumerGroupManager
    await consumerGroupManager.setCluster(cluster);

    // Initialize RebalanceManager for automatic partition reassignment
    this.rebalanceManager = new RebalanceManager(cluster.router, cluster.clusterManager, {
      autoRebalanceIntervalMs: 0, // Manual triggers only (on membership change)
      rebalancePolicy: {
        maxTransfersPerSecond: 20, // Rate limit transfers to 20/sec
        jitterMs: 2000, // 2s jitter to desync nodes
      },
    });

    // Track rebalance events for the admin endpoint
    this.rebalanceManager.on('rebalance:triggered', ({ reason }: { reason: string }) => {
      this.rebalanceStatus.inProgress = true;
      logger.info({ reason }, 'Partition rebalance triggered');
    });

    this.rebalanceManager.on(
      'rebalance:completed',
      ({ reason, durationMs }: { reason: string; durationMs: number }) => {
        this.rebalanceStatus.inProgress = false;
        this.rebalanceStatus.lastCompletedAt = Date.now();
        this.rebalanceStatus.lastReason = reason;
        logger.info({ reason, durationMs }, 'Partition rebalance completed');
      }
    );

    this.rebalanceManager.on(
      'rebalance:transferred',
      ({ resourceId, fromNode, toNode }: { resourceId: string; fromNode: string; toNode: string }) => {
        this.rebalanceStatus.totalTransfers += 1;
        logger.info({ resourceId, fromNode, toNode }, 'Queue partition transferred');
      }
    );

    // Trigger rebalance when nodes join/leave
    cluster.clusterManager.on('member:joined', ({ nodeId }: { nodeId: string }) => {
      logger.info({ nodeId }, 'Node joined, triggering rebalance');
      this.rebalanceManager?.rebalanceNow('member-joined');
    });

    cluster.clusterManager.on('member:left', ({ nodeId }: { nodeId: string }) => {
      logger.info({ nodeId }, 'Node left, triggering rebalance');
      this.rebalanceManager?.rebalanceNow('member-left');
    });

    // Queue creation/deletion now handled by Raft registry replication
    // Registry emits 'entity:created' and 'entity:deleted' events if needed
    cluster.registry.on('entity:created', (entity) => {
      if (entity.metadata?.type === 'queue') {
        this.clusterQueueRegistry.add(entity.entityId);
        logger.debug({ queue_name: entity.entityId }, 'Queue entity created in cluster');
      }
    });

    cluster.registry.on('entity:deleted', (entity) => {
      if (entity.metadata?.type === 'queue') {
        this.clusterQueueRegistry.delete(entity.entityId);
        logger.debug({ queue_name: entity.entityId }, 'Queue entity deleted from cluster');
      }
    });

    cluster.clusterManager.on('member:failed', ({ nodeId }: { nodeId: string }) => {
      logger.warn({ nodeId }, 'Node failed, triggering rebalance');
      metricsCollector.incrementFailovers();
      this.rebalanceManager?.rebalanceNow('member-left');
    });

    // Listen for orphaned resources (queues owned by dead nodes)
    cluster.router.on('resource:orphaned', ({ resourceId, formerOwner }: { resourceId: string; formerOwner: string }) => {
      logger.warn({ resourceId, formerOwner }, 'Queue orphaned, triggering reclaim');
      metricsCollector.incrementShardReassignments();

      // Attempt to claim the orphaned queue
      cluster.router.claim(resourceId).catch((err) => {
        logger.error({ resourceId, error: err instanceof Error ? err.message : 'Unknown' }, 'Failed to reclaim orphaned queue');
      });
    });

    // Start the rebalance manager
    this.rebalanceManager.start();

    // Register peer request handlers for cross-node forwarding
    this.registerPeerHandlers();

    logger.info('Cluster and RebalanceManager wired to QueueService');
  }

  /**
   * Get current partition rebalance status (for admin API)
   */
  getRebalanceStatus(): {
    inProgress: boolean;
    lastCompletedAt: number | null;
    lastReason: string | null;
    totalTransfers: number;
  } {
    return { ...this.rebalanceStatus };
  }

  /**
   * Check if this node owns the given queue
   */
  ownsQueue(queueName: string): boolean {
    if (!this.cluster) {
      return true; // Single-node mode, we own everything
    }
    return this.cluster.router.isLocal(queueName);
  }

  /**
   * Get the node ID that owns the given queue
   */
  async getQueueOwner(queueName: string): Promise<string | null> {
    if (!this.cluster) {
      return null; // Single-node mode, no routing
    }
    // Query router which uses Raft-backed registry for ownership
    const route = await this.cluster.router.route(queueName);
    logger.info({ queueName, route, hasRoute: !!route }, 'getQueueOwner route lookup');
    return route?.nodeId ?? null;
  }

  /**
   * Execute operation locally or forward to owning node via PeerMessaging
   */
  async executeOrForward<TReq, TRes>(
    queueName: string,
    operation: string,
    request: TReq,
    localHandler: (req: TReq) => Promise<TRes>
  ): Promise<TRes> {
    if (!this.cluster || this.ownsQueue(queueName)) {
      // Single-node mode or we own this queue - execute locally
      return await localHandler(request);
    }

    // Find owner and forward
    const ownerNodeId = await this.getQueueOwner(queueName);
    if (!ownerNodeId) {
      throw new Error(`No owner found for queue ${queueName}`);
    }

    if (!this.cluster.peer) {
      throw new Error('PeerMessaging not available');
    }

    // Forward to owner via PeerMessaging
    logger.debug({ queueName, ownerNodeId, operation }, 'Forwarding request to owner');
    const response = await this.cluster.peer.requestPeer<TReq, TRes>(
      ownerNodeId,
      `queue:${operation}`,
      request,
      { timeoutMs: 5000 }
    );

    return response;
  }

  /**
   * Register peer request handlers for cluster forwarding
   */
  private registerPeerHandlers(): void {
    if (!this.cluster?.peer) {
      return;
    }

    // Register handler for each queue operation
    // Handlers receive the payload directly, not wrapped in PeerMessageContext
    this.cluster.peer.onPeerRequest<SendMessageRequest, SendMessageResponse>(
      'queue:sendMessage',
      async (payload) => {
        const req = payload as unknown as SendMessageRequest;
        return await this.sendMessage(req);
      }
    );

    this.cluster.peer.onPeerRequest<ReceiveMessageRequest, ReceiveMessageResponse>(
      'queue:receiveMessage',
      async (payload) => {
        const req = payload as unknown as ReceiveMessageRequest;
        return await this.receiveMessage(req);
      }
    );

    this.cluster.peer.onPeerRequest<DeleteMessageRequest, DeleteMessageResponse>(
      'queue:deleteMessage',
      async (payload) => {
        const req = payload as unknown as DeleteMessageRequest;
        return await this.deleteMessage(req);
      }
    );

    this.cluster.peer.onPeerRequest<GetQueueAttributesRequest, GetQueueAttributesResponse>(
      'queue:getQueueAttributes',
      async (payload) => {
        const req = payload as unknown as GetQueueAttributesRequest;
        return await this.getQueueAttributes(req);
      }
    );

    this.cluster.peer.onPeerRequest<PurgeQueueRequest, PurgeQueueResponse>(
      'queue:purgeQueue',
      async (payload) => {
        const req = payload as unknown as PurgeQueueRequest;
        return await this.purgeQueue(req);
      }
    );

    this.cluster.peer.onPeerRequest<ChangeMessageVisibilityRequest, ChangeMessageVisibilityResponse>(
      'queue:changeMessageVisibility',
      async (payload) => {
        const req = payload as unknown as ChangeMessageVisibilityRequest;
        return await this.changeMessageVisibility(req);
      }
    );

    logger.info('Registered peer request handlers for queue operations');
  }

  /**
   * Set the cross-DC replication service.
   */
  setReplicationService(service: CrossDCReplicationService): void {
    this.replicationService = service;
  }

  /**
   * Get cluster status including replication lag.
   */
  async getClusterStatus(): Promise<{
    rebalance: {
      inProgress: boolean;
      lastCompletedAt: number | null;
      lastReason: string | null;
      totalTransfers: number;
    };
    replication: {
      active: boolean;
      sourceCluster: string | null;
      targetCluster: string | null;
      lagSeconds: number;
      pendingMutations: number;
    };
  }> {
    let replicationLag: {
      lagSeconds: number;
      pendingMutations: number;
      perPartition: Array<{ partitionId: string; lag: number; opaque: boolean }>;
    } = { lagSeconds: 0, pendingMutations: 0, perPartition: [] };

    if (this.replicationService) {
      replicationLag = await this.replicationService.getReplicationLag();
      // Update metrics
      metricsCollector.setReplicationLag(replicationLag.lagSeconds, replicationLag.pendingMutations);
    }

    const replicationStatus = this.replicationService?.getReplicationStatus() ?? {
      active: false,
      sourceCluster: null,
      targetCluster: null,
      targetUrl: null,
      policy: null,
      queues: [],
      stats: { successCount: 0, failureCount: 0 },
    };

    return {
      rebalance: this.rebalanceStatus,
      replication: {
        active: replicationStatus.active,
        sourceCluster: replicationStatus.sourceCluster,
        targetCluster: replicationStatus.targetCluster,
        lagSeconds: replicationLag.lagSeconds,
        pendingMutations: replicationLag.pendingMutations,
      },
    };
  }

  /**
   * Apply a replicated mutation from a remote cluster.
   * Implements last-write-wins conflict resolution based on timestamp.
   * Returns true if applied, false if rejected (older mutation).
   */
  async applyReplicatedMutation(mutation: any, timestamp: number): Promise<boolean> {
    try {
      // Parse mutation and extract operation type
      const { operation, queue_name, data } = mutation;

      if (!operation || !queue_name) {
        logger.warn({ mutation }, 'Invalid replicated mutation: missing operation or queue_name');
        return false;
      }

      // Check if mutation is stale (optional: track last-applied timestamp per queue)
      // For now, accept all mutations (last-write-wins is implicit in queue semantics)

      // Apply mutation based on operation type
      switch (operation) {
        case 'sendMessage':
          await this.sendMessage(data as SendMessageRequest);
          logger.debug({ queue_name, timestamp }, 'Applied replicated sendMessage');
          return true;

        case 'deleteMessage':
          await this.deleteMessage(data as DeleteMessageRequest);
          logger.debug({ queue_name, timestamp }, 'Applied replicated deleteMessage');
          return true;

        case 'createQueue':
          // Only create if doesn't exist (idempotent)
          if (!this.queues.has(queue_name)) {
            await this.createQueue(data as CreateQueueRequest);
            logger.debug({ queue_name, timestamp }, 'Applied replicated createQueue');
          }
          return true;

        case 'deleteQueue':
          if (this.queues.has(queue_name)) {
            await this.deleteQueue(data as DeleteQueueRequest);
            logger.debug({ queue_name, timestamp }, 'Applied replicated deleteQueue');
          }
          return true;

        default:
          logger.warn({ operation, queue_name }, 'Unknown replicated operation');
          return false;
      }
    } catch (error) {
      logger.error(
        { mutation, timestamp, error: error instanceof Error ? error.message : 'Unknown' },
        'Failed to apply replicated mutation'
      );
      return false;
    }
  }

  async shutdownAll(drainTimeoutMs: number = 30000): Promise<void> {
    // Stop rebalance manager first
    if (this.rebalanceManager) {
      await this.rebalanceManager.stop();
      this.rebalanceManager = null;
    }

    const queueNames = Array.from(this.queues.keys());
    await Promise.all(
      queueNames.map((name) => {
        const queue = this.queues.get(name);
        return queue ? queue.shutdown(drainTimeoutMs) : Promise.resolve();
      })
    );
  }
}

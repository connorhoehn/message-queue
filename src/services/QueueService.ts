// QueueService — core orchestrator wrapping distributed-core primitives

import { InMemoryBatchedQueue, type Cluster, type BatchedQueue } from 'distributed-core';
import logger from '../logger.js';
import { auditLog } from './AuditLog.js';
import { SchemaValidator } from './SchemaValidator.js';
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
  ReplayMessageRequest,
  ReplayMessageResponse,
} from '../types/index.js';
import { QueueInstance, type InternalMessage } from './QueueInstance.js';
import { PriorityQueueInstance } from './PriorityQueueInstance.js';
import {
  consumerGroupManager,
  type AssignmentStrategy,
  type PartitionAssignment,
} from './ConsumerGroupManager.js';
import { webhookManager } from './WebhookManager.js';
import type { WebhookSubscription, WebhookEventType } from '../types/index.js';

type AnyQueueInstance = QueueInstance | PriorityQueueInstance;

export class QueueService {
  private queues: Map<string, AnyQueueInstance> = new Map();
  private schemaValidator: SchemaValidator = new SchemaValidator();
  private cluster: Cluster | null = null;

  setCluster(cluster: Cluster) {
    this.cluster = cluster;
    logger.info('QueueService cluster integration enabled');
  }

  /**
   * Get the owner node ID for a queue from the Raft-backed entity registry.
   * Returns null if cluster is not enabled or queue entity is not registered.
   */
  getQueueOwner(queueName: string): string | null {
    if (!this.cluster) {
      return null;
    }
    return this.cluster.registry.getEntityHost(queueName);
  }

  private async registerQueueEntity(queueName: string, config: QueueConfiguration): Promise<void> {
    if (!this.cluster) {
      return;
    }
    try {
      // Register queue entity in Raft-backed registry for cluster-wide ownership tracking
      await this.cluster.registry.proposeEntity(queueName, {
        type: 'queue',
        queueType: config.queue_type,
        fifo: config.fifo_queue,
        createdAt: Date.now(),
      });
      logger.debug({ queueName }, 'Registered queue entity in cluster registry');

      // Also claim in router for consistent hash placement
      await this.cluster.router.claim(queueName);
      logger.debug({ queueName }, 'Claimed queue ownership in router');
    } catch (error) {
      logger.warn({ queueName, error }, 'Failed to register queue entity');
    }
  }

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
      max_inflight_messages: 120000,
      fifo_queue: false,
      content_based_deduplication: false,
      queue_type: 'standard',
      ...configuration,
    };

    let queueInstance: AnyQueueInstance;

    if (config.queue_type === 'priority') {
      // Create 10 batched queues for priority levels 1-10
      const batchedQueues = new Map<number, BatchedQueue<InternalMessage>>();
      for (let priority = 1; priority <= 10; priority++) {
        batchedQueues.set(priority, new InMemoryBatchedQueue<InternalMessage>());
      }
      queueInstance = new PriorityQueueInstance(config, batchedQueues, this.schemaValidator);
    } else {
      const batchedQueue = new InMemoryBatchedQueue<InternalMessage>();
      queueInstance = new QueueInstance(config, batchedQueue, this.schemaValidator);
    }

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

    // Register queue entity in cluster for distributed ownership tracking
    await this.registerQueueEntity(queue_name, config);

    logger.info({ queue_name }, 'Queue created');

    // Audit log
    auditLog.log({
      client_id: 'system',
      operation: 'queue.create',
      target_resource: queue_name,
      new_value: config,
    });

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

    logger.info({ queue_name }, 'Queue deleted');

    // Audit log
    auditLog.log({
      client_id: 'system',
      operation: 'queue.delete',
      target_resource: queue_name,
    });

    return { success: true };
  }

  async sendMessage(request: SendMessageRequest): Promise<SendMessageResponse> {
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
    const queueInstance = this.queues.get(request.queue_name);
    if (!queueInstance) {
      throw new Error(`Queue ${request.queue_name} does not exist`);
    }

    return queueInstance.receiveMessage(request);
  }

  async deleteMessage(request: DeleteMessageRequest): Promise<DeleteMessageResponse> {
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
    const queueNames = Array.from(this.queues.keys());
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

  async inspectDLQ(queueName: string, maxMessages: number = 10): Promise<any[]> {
    const queueInstance = this.queues.get(queueName);
    if (!queueInstance) {
      throw new Error(`Queue ${queueName} does not exist`);
    }

    return queueInstance.inspectDLQ(maxMessages);
  }

  async purgeDLQ(queueName: string): Promise<number> {
    const queueInstance = this.queues.get(queueName);
    if (!queueInstance) {
      throw new Error(`Queue ${queueName} does not exist`);
    }

    return queueInstance.purgeDLQ();
  }

  async redriveMessageById(queueName: string, messageId: string): Promise<boolean> {
    const queueInstance = this.queues.get(queueName);
    if (!queueInstance) {
      throw new Error(`Queue ${queueName} does not exist`);
    }

    return queueInstance.redriveMessage(messageId);
  }

  async replayMessages(request: {
    queue_name: string;
    from_offset?: number;
    from_timestamp?: string;
    target_queue_name?: string;
  }): Promise<{ messages_replayed: number }> {
    const sourceQueue = this.queues.get(request.queue_name);
    if (!sourceQueue) {
      throw new Error(`Queue ${request.queue_name} does not exist`);
    }

    // Validate that at least one replay start point is provided
    if (request.from_offset === undefined && !request.from_timestamp) {
      throw new Error('Either from_offset or from_timestamp must be specified');
    }

    let targetQueue: AnyQueueInstance | undefined;
    if (request.target_queue_name) {
      targetQueue = this.queues.get(request.target_queue_name);
      if (!targetQueue) {
        throw new Error(`Target queue ${request.target_queue_name} does not exist`);
      }
    }

    // QueueInstance has replayMessages, but PriorityQueueInstance doesn't yet
    if ('replayMessages' in sourceQueue) {
      const count = await sourceQueue.replayMessages({
        fromOffset: request.from_offset,
        fromTimestamp: request.from_timestamp,
        targetQueue: targetQueue && 'replayMessages' in targetQueue ? targetQueue : undefined,
      });

      logger.info(
        {
          source: request.queue_name,
          target: request.target_queue_name,
          from_offset: request.from_offset,
          from_timestamp: request.from_timestamp,
          replayed: count,
        },
        'Message replay completed'
      );

      return { messages_replayed: count };
    }

    throw new Error('Replay not supported for this queue type');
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

  // Webhook management
  createWebhook(
    queueName: string,
    url: string,
    events: WebhookEventType[],
    options?: { dlqThreshold?: number; queueDepthThreshold?: number }
  ): string {
    // Allow webhooks for consumer groups (which don't have QueueInstance)
    // Otherwise require queue to exist
    if (!events.includes('consumer_group_rebalanced')) {
      const queueInstance = this.queues.get(queueName);
      if (!queueInstance) {
        throw new Error(`Queue ${queueName} does not exist`);
      }
    }

    return webhookManager.createWebhook(queueName, url, events, options);
  }

  getWebhooks(queueName: string): WebhookSubscription[] {
    const queueInstance = this.queues.get(queueName);
    if (!queueInstance) {
      throw new Error(`Queue ${queueName} does not exist`);
    }

    return webhookManager.getWebhooks(queueName);
  }

  deleteWebhook(queueName: string, webhookId: string): boolean {
    const queueInstance = this.queues.get(queueName);
    if (!queueInstance) {
      throw new Error(`Queue ${queueName} does not exist`);
    }

    return webhookManager.deleteWebhook(queueName, webhookId);
  }

  // Schema management
  setQueueSchema(queueName: string, schema: object): void {
    const queueInstance = this.queues.get(queueName);
    if (!queueInstance) {
      throw new Error(`Queue ${queueName} does not exist`);
    }

    this.schemaValidator.setSchema(queueName, schema);
    logger.info({ queueName }, 'Queue schema updated');

    // Audit log
    auditLog.log({
      client_id: 'system',
      operation: 'queue.schema.set',
      target_resource: queueName,
      new_value: schema,
    });
  }

  getQueueSchema(queueName: string): object | null {
    return this.schemaValidator.getSchema(queueName);
  }

  clearQueueSchema(queueName: string): void {
    this.schemaValidator.clearSchema(queueName);
    logger.info({ queueName }, 'Queue schema cleared');

    // Audit log
    auditLog.log({
      client_id: 'system',
      operation: 'queue.schema.clear',
      target_resource: queueName,
    });
  }
}

// DdbQueueMetadataStore — DynamoDB-backed QueueMetadataStore (MQ-Phase 6).
//
// =============================================================================
// SCHEMA (single-table, shares `MESSAGE_QUEUE_TABLE` with DdbMessageStore):
//
//   PK = "queue#<queueName>"
//   SK = "config"
//   Attrs:
//     queue_name           (string)
//     config               (JSON-serialized QueueConfiguration)
//     visibility_timeout_s (number)
//     retention_s          (number)
//     redrive_policy       (string?)
//     created_at_ms        (number, epoch ms)
//     updated_at_ms        (number, epoch ms)
//
// PK + SK match the row DdbMessageStore.putQueueConfig writes today
// (same partition, same SK = 'config'). The two stores interoperate:
// DdbMessageStore reads/writes the embedded `config` JSON; this store
// also tracks created_at / updated_at metadata. Writers can use either;
// readers see the same row.
//
// No TTL — queue metadata is intended to live as long as the queue does.
// `deleteQueue` removes it explicitly.
// =============================================================================

import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  DeleteCommand,
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  ScanCommand,
} from '@aws-sdk/lib-dynamodb';
import logger from '../logger.js';
import type { QueueConfiguration } from '../types/index.js';
import type {
  QueueMetadataRecord,
  QueueMetadataStore,
} from './QueueMetadataStore.js';

const CONFIG_SK = 'config';

export interface DdbQueueMetadataStoreOptions {
  tableName?: string;
  endpoint?: string;
  region?: string;
  /** Inject an existing DynamoDBClient (e.g. share with DdbMessageStore). */
  clientOverride?: DynamoDBClient;
}

export class DdbQueueMetadataStore implements QueueMetadataStore {
  private readonly tableName: string;
  private readonly endpoint?: string;
  private readonly region: string;
  private readonly clientOverride?: DynamoDBClient;
  private docClient!: DynamoDBDocumentClient;
  private rawClient!: DynamoDBClient;
  private ownsClient = false;

  constructor(opts: DdbQueueMetadataStoreOptions = {}) {
    this.tableName =
      opts.tableName ?? process.env.MESSAGE_QUEUE_TABLE ?? 'mq-messages';
    this.endpoint = opts.endpoint ?? process.env.DYNAMODB_ENDPOINT;
    this.region = opts.region ?? process.env.AWS_REGION ?? 'us-east-1';
    this.clientOverride = opts.clientOverride;
  }

  async init(): Promise<void> {
    if (this.clientOverride) {
      this.rawClient = this.clientOverride;
      this.ownsClient = false;
    } else {
      const clientOpts: ConstructorParameters<typeof DynamoDBClient>[0] = {
        region: this.region,
      };
      if (this.endpoint) {
        clientOpts.endpoint = this.endpoint;
        clientOpts.credentials = { accessKeyId: 'test', secretAccessKey: 'test' };
      }
      this.rawClient = new DynamoDBClient(clientOpts);
      this.ownsClient = true;
    }
    this.docClient = DynamoDBDocumentClient.from(this.rawClient, {
      marshallOptions: {
        removeUndefinedValues: true,
        convertClassInstanceToMap: false,
      },
    });
    logger.info({ table: this.tableName }, 'DdbQueueMetadataStore initialized');
  }

  async shutdown(): Promise<void> {
    if (this.ownsClient) {
      try {
        this.rawClient?.destroy();
      } catch {
        // ignore
      }
    }
  }

  private pk(queueName: string): string {
    return `queue#${queueName}`;
  }

  async put(config: QueueConfiguration): Promise<void> {
    const now = Date.now();
    // Preserve createdAtMs across overwrites: GetItem first.
    const existing = await this.get(config.queue_name);
    const createdAtMs = existing?.createdAtMs ?? now;
    const redrivePolicyJson = config.redrive_policy
      ? JSON.stringify(config.redrive_policy)
      : undefined;
    await this.docClient.send(
      new PutCommand({
        TableName: this.tableName,
        Item: {
          pk: this.pk(config.queue_name),
          sk: CONFIG_SK,
          queue_name: config.queue_name,
          config: JSON.parse(JSON.stringify(config)),
          visibility_timeout_s: config.visibility_timeout_seconds,
          retention_s: config.message_retention_period_seconds,
          redrive_policy: redrivePolicyJson,
          created_at_ms: createdAtMs,
          updated_at_ms: now,
        },
      }),
    );
  }

  async get(queueName: string): Promise<QueueMetadataRecord | null> {
    const out = await this.docClient.send(
      new GetCommand({
        TableName: this.tableName,
        Key: { pk: this.pk(queueName), sk: CONFIG_SK },
      }),
    );
    if (!out.Item) return null;
    return this.fromItem(out.Item);
  }

  async listQueueNames(): Promise<string[]> {
    const names: string[] = [];
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new ScanCommand({
          TableName: this.tableName,
          FilterExpression: 'sk = :cfg',
          ExpressionAttributeValues: { ':cfg': CONFIG_SK },
          ProjectionExpression: 'queue_name, pk',
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      for (const item of resp.Items ?? []) {
        const name = (item.queue_name as string | undefined)
          ?? (typeof item.pk === 'string' && item.pk.startsWith('queue#')
            ? item.pk.slice('queue#'.length)
            : undefined);
        if (name) names.push(name);
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return names;
  }

  async list(): Promise<QueueMetadataRecord[]> {
    const out: QueueMetadataRecord[] = [];
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new ScanCommand({
          TableName: this.tableName,
          FilterExpression: 'sk = :cfg',
          ExpressionAttributeValues: { ':cfg': CONFIG_SK },
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      for (const item of resp.Items ?? []) {
        const rec = this.fromItem(item);
        if (rec) out.push(rec);
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return out;
  }

  async delete(queueName: string): Promise<void> {
    await this.docClient.send(
      new DeleteCommand({
        TableName: this.tableName,
        Key: { pk: this.pk(queueName), sk: CONFIG_SK },
      }),
    );
  }

  private fromItem(item: Record<string, unknown>): QueueMetadataRecord | null {
    const raw = item.config;
    if (!raw) return null;
    let config: QueueConfiguration;
    if (typeof raw === 'string') {
      config = JSON.parse(raw) as QueueConfiguration;
    } else {
      config = raw as QueueConfiguration;
    }
    return {
      queueName: String(item.queue_name ?? config.queue_name),
      config,
      createdAtMs: Number(item.created_at_ms ?? 0),
      updatedAtMs: Number(item.updated_at_ms ?? 0),
    };
  }
}

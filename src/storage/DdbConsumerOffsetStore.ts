// DdbConsumerOffsetStore — DynamoDB-backed ConsumerOffsetStore (MQ-Phase 6).
//
// =============================================================================
// SCHEMA (single-table, shares `MESSAGE_QUEUE_TABLE` with the other
// Ddb*Store classes; PK prefix `offset#` keeps these rows distinct from
// queue / lease / dlq / redrive partitions):
//
//   PK = "offset#<groupId>"
//   SK = "partition#<partitionId>"
//   Attrs:
//     group_id           (string)
//     partition          (string)
//     committed_offset   (number)
//     last_commit_ms     (number, epoch ms)
//
// All committed offsets for one consumer group co-locate in a single
// partition — bounded and small (config.consumerGroupPartitions, default
// 10). listPartitionsForGroup is a single PK Query.
//
// No TTL: offsets are intended to persist for the lifetime of the
// consumer group. clearGroup() removes them explicitly when a group is
// dropped.
// =============================================================================

import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  BatchWriteCommand,
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  QueryCommand,
  ScanCommand,
} from '@aws-sdk/lib-dynamodb';
import logger from '../logger.js';
import type {
  ConsumerOffsetRecord,
  ConsumerOffsetStore,
} from './ConsumerOffsetStore.js';

const OFFSET_PK_PREFIX = 'offset#';
const OFFSET_SK_PREFIX = 'partition#';

export interface DdbConsumerOffsetStoreOptions {
  tableName?: string;
  endpoint?: string;
  region?: string;
  /** Inject an existing DynamoDBClient (e.g. share with DdbMessageStore). */
  clientOverride?: DynamoDBClient;
}

export class DdbConsumerOffsetStore implements ConsumerOffsetStore {
  private readonly tableName: string;
  private readonly endpoint?: string;
  private readonly region: string;
  private readonly clientOverride?: DynamoDBClient;
  private docClient!: DynamoDBDocumentClient;
  private rawClient!: DynamoDBClient;
  private ownsClient = false;

  constructor(opts: DdbConsumerOffsetStoreOptions = {}) {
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
    logger.info({ table: this.tableName }, 'DdbConsumerOffsetStore initialized');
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

  private pk(groupId: string): string {
    return `${OFFSET_PK_PREFIX}${groupId}`;
  }

  private sk(partition: string): string {
    return `${OFFSET_SK_PREFIX}${partition}`;
  }

  async commit(groupId: string, partition: string, offset: number): Promise<void> {
    const now = Date.now();
    await this.docClient.send(
      new PutCommand({
        TableName: this.tableName,
        Item: {
          pk: this.pk(groupId),
          sk: this.sk(partition),
          group_id: groupId,
          partition,
          committed_offset: offset,
          last_commit_ms: now,
        },
      }),
    );
  }

  async fetch(
    groupId: string,
    partition: string,
  ): Promise<ConsumerOffsetRecord | null> {
    const out = await this.docClient.send(
      new GetCommand({
        TableName: this.tableName,
        Key: { pk: this.pk(groupId), sk: this.sk(partition) },
      }),
    );
    if (!out.Item) return null;
    return this.fromItem(out.Item);
  }

  async listPartitionsForGroup(groupId: string): Promise<string[]> {
    const out: string[] = [];
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': this.pk(groupId) },
          // `partition` is a DynamoDB reserved word.
          ProjectionExpression: '#partition',
          ExpressionAttributeNames: { '#partition': 'partition' },
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      for (const item of resp.Items ?? []) {
        if (typeof item.partition === 'string') {
          out.push(item.partition);
        }
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return out;
  }

  async clearGroup(groupId: string): Promise<void> {
    const pk = this.pk(groupId);
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': pk },
          ProjectionExpression: 'pk, sk',
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      const items = (resp.Items ?? []) as Array<{ pk: string; sk: string }>;
      for (let i = 0; i < items.length; i += 25) {
        const chunk = items.slice(i, i + 25);
        await this.docClient.send(
          new BatchWriteCommand({
            RequestItems: {
              [this.tableName]: chunk.map((it) => ({
                DeleteRequest: { Key: { pk: it.pk, sk: it.sk } },
              })),
            },
          }),
        );
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
  }

  async listGroups(): Promise<ReadonlyArray<string>> {
    // Offsets for all groups live under distinct PKs, so discovery is a
    // paginated Scan filtered on the `offset#` PK prefix. Bounded by
    // (groups x partitions) rows — small in practice; admin-only caller.
    const groupIds = new Set<string>();
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new ScanCommand({
          TableName: this.tableName,
          FilterExpression: 'begins_with(#pk, :prefix)',
          ExpressionAttributeNames: { '#pk': 'pk', '#gid': 'group_id' },
          ExpressionAttributeValues: { ':prefix': OFFSET_PK_PREFIX },
          ProjectionExpression: '#pk, #gid',
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      for (const item of resp.Items ?? []) {
        const groupId =
          typeof item.group_id === 'string'
            ? item.group_id
            : String(item.pk ?? '').slice(OFFSET_PK_PREFIX.length);
        if (groupId) groupIds.add(groupId);
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return Array.from(groupIds);
  }

  private fromItem(item: Record<string, unknown>): ConsumerOffsetRecord {
    return {
      groupId: String(item.group_id),
      partition: String(item.partition),
      offset: Number(item.committed_offset ?? 0),
      committedAtMs: Number(item.last_commit_ms ?? 0),
    };
  }
}

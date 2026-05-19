// DdbAuditStore — durable audit-log persistence for `AuditLog` (P5.4).
//
// =============================================================================
// SCHEMA (single-table, shares `MESSAGE_QUEUE_TABLE` with the other Ddb*
// stores; PK is distinct from message / lease / dlq rows):
//
//   PK = "audit#log"             (single partition — admin op volume is low)
//   SK = "<atMs (16-char zero-padded)>#<sequence>"
//
// `ttl` (epoch seconds) is set to `atMs/1000 + AUDIT_TTL_SECONDS` so old
// rows are auto-pruned by DDB TTL. Default 365 days — operators
// occasionally need a year of compliance history.
//
// Zero-padded SK lets a Query with ScanIndexForward=false return
// newest-first naturally for paginated reads.
// =============================================================================

import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  DynamoDBDocumentClient,
  PutCommand,
  QueryCommand,
  DeleteCommand,
} from '@aws-sdk/lib-dynamodb';
import logger from '../logger.js';
import type { AuditEntry, AuditListOptions, AuditStore } from './AuditStore.js';

const AUDIT_PK = 'audit#log';
const TS_PAD = 16;
const AUDIT_TTL_SECONDS = 365 * 24 * 60 * 60;

export interface DdbAuditStoreOptions {
  tableName?: string;
  endpoint?: string;
  region?: string;
  clientOverride?: DynamoDBClient;
}

export class DdbAuditStore implements AuditStore {
  private readonly tableName: string;
  private readonly endpoint?: string;
  private readonly region: string;
  private readonly clientOverride?: DynamoDBClient;
  private docClient!: DynamoDBDocumentClient;
  private rawClient!: DynamoDBClient;
  private ownsClient = false;
  private sequence = 0;

  constructor(opts: DdbAuditStoreOptions = {}) {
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
    logger.info({ table: this.tableName }, 'DdbAuditStore initialized');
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

  private sk(atMs: number): string {
    // Two-component SK so multiple entries within the same millisecond
    // remain ordered + unique. Sequence resets per-process — that's
    // fine because the ms component dominates.
    const seq = (this.sequence++).toString().padStart(6, '0');
    return `${String(atMs).padStart(TS_PAD, '0')}#${seq}`;
  }

  async put(entry: AuditEntry): Promise<void> {
    const atMs = Date.parse(entry.timestamp);
    const ttl = Math.floor((Number.isFinite(atMs) ? atMs : Date.now()) / 1000) + AUDIT_TTL_SECONDS;
    await this.docClient.send(
      new PutCommand({
        TableName: this.tableName,
        Item: {
          pk: AUDIT_PK,
          sk: this.sk(Number.isFinite(atMs) ? atMs : Date.now()),
          timestamp: entry.timestamp,
          client_id: entry.client_id,
          operation: entry.operation,
          target_resource: entry.target_resource,
          ...(entry.old_value !== undefined ? { old_value: entry.old_value } : {}),
          ...(entry.new_value !== undefined ? { new_value: entry.new_value } : {}),
          ttl,
        },
      }),
    );
  }

  async list(opts: AuditListOptions = {}): Promise<AuditEntry[]> {
    const limit = Math.max(1, Math.min(1000, opts.limit ?? 100));
    const offset = Math.max(0, opts.offset ?? 0);
    const out: AuditEntry[] = [];
    let exclusiveStartKey: Record<string, unknown> | undefined;
    let skipped = 0;
    do {
      const resp = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': AUDIT_PK },
          ScanIndexForward: false, // newest-first
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      for (const item of (resp.Items ?? []) as Array<Record<string, unknown>>) {
        if (skipped < offset) {
          skipped++;
          continue;
        }
        out.push({
          timestamp: String(item.timestamp),
          client_id: String(item.client_id),
          operation: String(item.operation),
          target_resource: String(item.target_resource),
          old_value: item.old_value,
          new_value: item.new_value,
        });
        if (out.length >= limit) return out;
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return out;
  }

  async count(): Promise<number> {
    // Approximate via a Select=COUNT scan; cheap for the single audit
    // partition's typical volume. Operators expecting >100k rows
    // should rely on dashboards rather than this endpoint.
    let total = 0;
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': AUDIT_PK },
          Select: 'COUNT',
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      total += resp.Count ?? 0;
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return total;
  }

  async clear(): Promise<void> {
    // Test/admin helper. Not batched — audit volume is low.
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': AUDIT_PK },
          ProjectionExpression: 'pk, sk',
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      for (const item of (resp.Items ?? []) as Array<Record<string, unknown>>) {
        await this.docClient.send(
          new DeleteCommand({
            TableName: this.tableName,
            Key: { pk: item.pk, sk: item.sk },
          }),
        );
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
  }
}

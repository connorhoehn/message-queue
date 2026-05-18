// DdbDlqStore — DynamoDB-backed durable DLQ + redrive-audit (MQ-Phase 3).
//
// =============================================================================
// SCHEMA (single-table, shares `MESSAGE_QUEUE_TABLE` with the other Ddb*
// stores; PK prefix-distinct from message + lease rows):
//
//   DLQ rows:
//     PK = "dlq#<queueName>"
//     SK = "dlq#<deadAtMs (16-char zero-padded)>#<messageId>"
//
//   Redrive audit rows:
//     PK = "redrive-log#<sourceQueue>"
//     SK = "<auditAtMs (16-char zero-padded)>#<auditId>"
//
// All rows carry a `ttl` (epoch seconds) so they're auto-pruned by DDB
// TTL. Defaults: 30d for DLQ rows, 365d for audit rows.
//
// SK uses a zero-padded ms timestamp so a Query with ScanIndexForward=false
// returns newest-first naturally — handy for the dashboards endpoint and
// for `listDlqRecords({ limit: N })`.
// =============================================================================

import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  BatchWriteCommand,
  DeleteCommand,
  DynamoDBDocumentClient,
  PutCommand,
  QueryCommand,
} from '@aws-sdk/lib-dynamodb';
import logger from '../logger.js';
import type {
  DlqListOptions,
  DlqRecord,
  DlqStore,
  RedriveAuditRecord,
} from './DlqStore.js';

const DLQ_PK_PREFIX = 'dlq#';
const DLQ_SK_PREFIX = 'dlq#';
const REDRIVE_PK_PREFIX = 'redrive-log#';
const TS_PAD = 16;

const DLQ_TTL_SECONDS = 30 * 24 * 60 * 60;      // 30 days
const AUDIT_TTL_SECONDS = 365 * 24 * 60 * 60;   // 365 days

export interface DdbDlqStoreOptions {
  tableName?: string;
  endpoint?: string;
  region?: string;
  clientOverride?: DynamoDBClient;
}

export class DdbDlqStore implements DlqStore {
  private readonly tableName: string;
  private readonly endpoint?: string;
  private readonly region: string;
  private readonly clientOverride?: DynamoDBClient;
  private docClient!: DynamoDBDocumentClient;
  private rawClient!: DynamoDBClient;
  private ownsClient = false;

  constructor(opts: DdbDlqStoreOptions = {}) {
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
    logger.info({ table: this.tableName }, 'DdbDlqStore initialized');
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

  private dlqPk(queueName: string): string {
    return `${DLQ_PK_PREFIX}${queueName}`;
  }

  private dlqSk(deadAtMs: number, messageId: string): string {
    return `${DLQ_SK_PREFIX}${String(deadAtMs).padStart(TS_PAD, '0')}#${messageId}`;
  }

  private auditPk(sourceQueue: string): string {
    return `${REDRIVE_PK_PREFIX}${sourceQueue}`;
  }

  private auditSk(auditAtMs: number, auditId: string): string {
    return `${String(auditAtMs).padStart(TS_PAD, '0')}#${auditId}`;
  }

  async putDlqRecord(record: DlqRecord): Promise<void> {
    await this.docClient.send(
      new PutCommand({
        TableName: this.tableName,
        Item: {
          pk: this.dlqPk(record.queueName),
          sk: this.dlqSk(record.deadAtMs, record.messageId),
          messageId: record.messageId,
          queueName: record.queueName,
          sourceQueue: record.sourceQueue,
          payload: record.payload,
          error: record.error,
          attempts: record.attempts,
          deadAtMs: record.deadAtMs,
          ttl: Math.floor(record.deadAtMs / 1000) + DLQ_TTL_SECONDS,
          // P4.3 — origin event-catalog declaration. Attrs are omitted
          // when absent to keep older rows untouched.
          ...(record.eventDeclaration?.name
            ? { evtName: record.eventDeclaration.name }
            : {}),
          ...(record.eventDeclaration?.version !== undefined
            ? { evtVersion: record.eventDeclaration.version }
            : {}),
        },
      }),
    );
  }

  async listDlqRecords(
    queueName: string,
    opts: DlqListOptions = {},
  ): Promise<DlqRecord[]> {
    const limit = opts.limit ?? 100;
    const minAgeMs = (opts.minAgeSeconds ?? 0) * 1000;
    const out: DlqRecord[] = [];
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': this.dlqPk(queueName) },
          ScanIndexForward: false, // newest first
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      const items = (resp.Items ?? []) as Array<Record<string, unknown>>;
      for (const item of items) {
        const deadAtMs = Number(item.deadAtMs);
        if (minAgeMs > 0 && Date.now() - deadAtMs < minAgeMs) continue;
        const evtName = item.evtName === undefined ? undefined : String(item.evtName);
        const evtVersion =
          item.evtVersion === undefined ? undefined : Number(item.evtVersion);
        out.push({
          messageId: String(item.messageId),
          queueName: String(item.queueName),
          sourceQueue: String(item.sourceQueue),
          payload: String(item.payload ?? ''),
          error: String(item.error ?? ''),
          attempts: Number(item.attempts ?? 0),
          deadAtMs,
          ...(evtName
            ? {
                eventDeclaration: {
                  name: evtName,
                  ...(Number.isFinite(evtVersion) ? { version: evtVersion as number } : {}),
                },
              }
            : {}),
        });
        if (out.length >= limit) return out;
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return out;
  }

  async deleteDlqRecord(
    queueName: string,
    messageId: string,
    deadAtMs: number,
  ): Promise<void> {
    await this.docClient.send(
      new DeleteCommand({
        TableName: this.tableName,
        Key: {
          pk: this.dlqPk(queueName),
          sk: this.dlqSk(deadAtMs, messageId),
        },
      }),
    );
  }

  async clearDlqRecords(queueName: string): Promise<void> {
    const pk = this.dlqPk(queueName);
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

  async putAuditRecord(record: RedriveAuditRecord): Promise<void> {
    await this.docClient.send(
      new PutCommand({
        TableName: this.tableName,
        Item: {
          pk: this.auditPk(record.sourceQueue),
          sk: this.auditSk(record.auditAtMs, record.auditId),
          auditId: record.auditId,
          sourceQueue: record.sourceQueue,
          targetQueue: record.targetQueue,
          actor: record.actor,
          requestedMax: record.requestedMax,
          redrivenCount: record.redrivenCount,
          minAgeSeconds: record.minAgeSeconds,
          auditAtMs: record.auditAtMs,
          ttl: Math.floor(record.auditAtMs / 1000) + AUDIT_TTL_SECONDS,
          // Phase 4.4: written only when present so legacy items (no
          // idempotency_key supplied) stay byte-identical to pre-4.4 shape.
          ...(record.idempotencyKey !== undefined
            ? { idempotencyKey: record.idempotencyKey }
            : {}),
        },
      }),
    );
  }

  async listAuditRecords(
    sourceQueue: string,
    limit: number = 100,
  ): Promise<RedriveAuditRecord[]> {
    const out: RedriveAuditRecord[] = [];
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': this.auditPk(sourceQueue) },
          ScanIndexForward: false,
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      const items = (resp.Items ?? []) as Array<Record<string, unknown>>;
      for (const item of items) {
        out.push({
          auditId: String(item.auditId),
          sourceQueue: String(item.sourceQueue),
          targetQueue: String(item.targetQueue),
          actor: String(item.actor ?? ''),
          requestedMax: Number(item.requestedMax ?? 0),
          redrivenCount: Number(item.redrivenCount ?? 0),
          minAgeSeconds: item.minAgeSeconds === undefined || item.minAgeSeconds === null
            ? undefined
            : Number(item.minAgeSeconds),
          auditAtMs: Number(item.auditAtMs),
          idempotencyKey:
            item.idempotencyKey === undefined || item.idempotencyKey === null
              ? undefined
              : String(item.idempotencyKey),
        });
        if (out.length >= limit) return out;
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return out;
  }
}

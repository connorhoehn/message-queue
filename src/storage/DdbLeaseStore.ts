// DdbLeaseStore — DynamoDB-backed durable LeaseStore (MQ-Phase 2).
//
// =============================================================================
// SCHEMA (single-table, shares `MESSAGE_QUEUE_TABLE` with DdbMessageStore):
//
//   PK = "queue#<queueName>"
//   SK = "lease#<receiptHandle>"
//   Attrs:
//     messageId        (string)
//     claimedBy        (string)
//     claimedUntilMs   (number, epoch ms)
//     leasedAtMs       (number, epoch ms)
//     attemptCount     (number)
//     ttl              (number, epoch seconds; DDB TTL hint)
//
// PK matches DdbMessageStore so a queue's leases co-locate with its
// config + message bodies. SK prefix `lease#` sorts AFTER `msg#` and
// `config` in the partition (DDB lex order) so an existing PK scan in
// DdbMessageStore that filters on `begins_with(sk, 'msg#')` is
// unaffected.
//
// Atomic operations:
//   - tryClaim: PutItem with ConditionExpression
//       attribute_not_exists(pk) OR claimedUntilMs < :now
//     Catches `ConditionalCheckFailedException` and returns false.
//
//   - release: DeleteItem with ConditionExpression
//       attribute_exists(pk) AND claimedBy = :owner
//
//   - extend: UpdateItem with ConditionExpression
//       claimedBy = :owner AND claimedUntilMs > :now
//
//   - reapExpired: Query for PK = "queue#X" AND begins_with(sk, "lease#"),
//     filter on claimedUntilMs <= now, then per-row conditional Delete
//     (skip rows that were extended since the Query — eventual
//     consistency is safe; the lease either stays claimed or is reaped
//     on the next sweep).
//
// TTL: stored on every row at `(claimedUntilMs / 1000) + LEASE_TTL_GRACE_S`
// so DDB will auto-prune leases even if a worker crashes and we never
// sweep. Default grace = 1 hour to give the in-process sweep ample window
// to reap first.
// =============================================================================

import {
  ConditionalCheckFailedException,
  DynamoDBClient,
} from '@aws-sdk/client-dynamodb';
import {
  DeleteCommand,
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  QueryCommand,
  UpdateCommand,
} from '@aws-sdk/lib-dynamodb';
import logger from '../logger.js';
import type { LeaseRecord, LeaseStore } from './LeaseStore.js';

const LEASE_SK_PREFIX = 'lease#';
const LEASE_TTL_GRACE_S = 60 * 60; // 1h beyond claimedUntil

export interface DdbLeaseStoreOptions {
  /** Table name. Defaults to env or "mq-messages". */
  tableName?: string;
  endpoint?: string;
  region?: string;
  /** Inject an existing DynamoDBClient (e.g. share with DdbMessageStore). */
  clientOverride?: DynamoDBClient;
}

export class DdbLeaseStore implements LeaseStore {
  private readonly tableName: string;
  private readonly endpoint?: string;
  private readonly region: string;
  private readonly clientOverride?: DynamoDBClient;
  private docClient!: DynamoDBDocumentClient;
  private rawClient!: DynamoDBClient;
  /** When clientOverride was supplied we do NOT own the connection. */
  private ownsClient = false;

  constructor(opts: DdbLeaseStoreOptions = {}) {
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
    logger.info({ table: this.tableName }, 'DdbLeaseStore initialized');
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

  private sk(receiptHandle: string): string {
    return `${LEASE_SK_PREFIX}${receiptHandle}`;
  }

  private toItem(queueName: string, r: LeaseRecord): Record<string, unknown> {
    return {
      pk: this.pk(queueName),
      sk: this.sk(r.receiptHandle),
      receiptHandle: r.receiptHandle,
      messageId: r.messageId,
      claimedBy: r.claimedBy,
      claimedUntilMs: r.claimedUntilMs,
      leasedAtMs: r.leasedAtMs,
      attemptCount: r.attemptCount,
      ttl: Math.floor(r.claimedUntilMs / 1000) + LEASE_TTL_GRACE_S,
    };
  }

  private fromItem(item: Record<string, unknown>): LeaseRecord {
    return {
      receiptHandle: item.receiptHandle as string,
      messageId: item.messageId as string,
      claimedBy: item.claimedBy as string,
      claimedUntilMs: Number(item.claimedUntilMs),
      leasedAtMs: Number(item.leasedAtMs),
      attemptCount: Number(item.attemptCount),
    };
  }

  async tryClaim(queueName: string, record: LeaseRecord): Promise<boolean> {
    try {
      await this.docClient.send(
        new PutCommand({
          TableName: this.tableName,
          Item: this.toItem(queueName, record),
          ConditionExpression:
            'attribute_not_exists(pk) OR claimedUntilMs < :now',
          ExpressionAttributeValues: { ':now': Date.now() },
        }),
      );
      return true;
    } catch (err) {
      if (err instanceof ConditionalCheckFailedException) {
        return false;
      }
      // For any name-shape that ddb-local may use (the conditional check
      // sometimes surfaces as a generic error with the right name).
      if ((err as { name?: string })?.name === 'ConditionalCheckFailedException') {
        return false;
      }
      throw err;
    }
  }

  async release(
    queueName: string,
    receiptHandle: string,
    owner: string,
  ): Promise<boolean> {
    try {
      await this.docClient.send(
        new DeleteCommand({
          TableName: this.tableName,
          Key: { pk: this.pk(queueName), sk: this.sk(receiptHandle) },
          ConditionExpression: 'attribute_exists(pk) AND claimedBy = :owner',
          ExpressionAttributeValues: { ':owner': owner },
        }),
      );
      return true;
    } catch (err) {
      if (
        err instanceof ConditionalCheckFailedException ||
        (err as { name?: string })?.name === 'ConditionalCheckFailedException'
      ) {
        return false;
      }
      throw err;
    }
  }

  async extend(
    queueName: string,
    receiptHandle: string,
    owner: string,
    newClaimedUntilMs: number,
  ): Promise<number | null> {
    try {
      await this.docClient.send(
        new UpdateCommand({
          TableName: this.tableName,
          Key: { pk: this.pk(queueName), sk: this.sk(receiptHandle) },
          UpdateExpression: 'SET claimedUntilMs = :until, #ttl = :ttl',
          ConditionExpression: 'claimedBy = :owner AND claimedUntilMs > :now',
          ExpressionAttributeNames: { '#ttl': 'ttl' },
          ExpressionAttributeValues: {
            ':owner': owner,
            ':until': newClaimedUntilMs,
            ':ttl': Math.floor(newClaimedUntilMs / 1000) + LEASE_TTL_GRACE_S,
            ':now': Date.now(),
          },
        }),
      );
      return newClaimedUntilMs;
    } catch (err) {
      if (
        err instanceof ConditionalCheckFailedException ||
        (err as { name?: string })?.name === 'ConditionalCheckFailedException'
      ) {
        return null;
      }
      throw err;
    }
  }

  async get(queueName: string, receiptHandle: string): Promise<LeaseRecord | null> {
    const out = await this.docClient.send(
      new GetCommand({
        TableName: this.tableName,
        Key: { pk: this.pk(queueName), sk: this.sk(receiptHandle) },
      }),
    );
    if (!out.Item) return null;
    return this.fromItem(out.Item);
  }

  async reapExpired(queueName: string, nowMs: number): Promise<LeaseRecord[]> {
    const pk = this.pk(queueName);
    const reaped: LeaseRecord[] = [];
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk AND begins_with(sk, :prefix)',
          FilterExpression: 'claimedUntilMs <= :now',
          ExpressionAttributeValues: {
            ':pk': pk,
            ':prefix': LEASE_SK_PREFIX,
            ':now': nowMs,
          },
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      const items = (resp.Items ?? []) as Array<Record<string, unknown>>;
      for (const item of items) {
        const record = this.fromItem(item);
        try {
          await this.docClient.send(
            new DeleteCommand({
              TableName: this.tableName,
              Key: { pk: this.pk(queueName), sk: this.sk(record.receiptHandle) },
              // Only delete if STILL expired (i.e. nobody extended between
              // the Query and now).
              ConditionExpression: 'claimedUntilMs <= :now',
              ExpressionAttributeValues: { ':now': nowMs },
            }),
          );
          reaped.push(record);
        } catch (err) {
          if (
            err instanceof ConditionalCheckFailedException ||
            (err as { name?: string })?.name === 'ConditionalCheckFailedException'
          ) {
            // Was extended between Query and Delete; skip.
            continue;
          }
          throw err;
        }
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return reaped;
  }

  async clearQueue(queueName: string): Promise<void> {
    const pk = this.pk(queueName);
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk AND begins_with(sk, :prefix)',
          ExpressionAttributeValues: { ':pk': pk, ':prefix': LEASE_SK_PREFIX },
          ProjectionExpression: 'pk, sk',
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      const items = (resp.Items ?? []) as Array<{ pk: string; sk: string }>;
      for (const item of items) {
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

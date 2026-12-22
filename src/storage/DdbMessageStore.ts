// DdbMessageStore — DynamoDB-backed durable MessageStore (MQ-Phase 1).
//
// =============================================================================
// SCHEMA (single-table design, table name from MESSAGE_QUEUE_TABLE env var,
// default "mq-messages"):
//
//   PK (partition key, string): "queue#<queueName>"
//   SK (sort key, string):
//     - "config"                                       <- queue config row
//     - "msg#<enqueuedAtMs (16-char zero-padded)>#<id>" <- message row
//
// JUSTIFICATION:
//   - PK = "queue#<name>" gives us a clean per-queue partition. All a
//     queue's data (config + every message body) co-locates, so listing,
//     count, and delete-queue cleanup are single PK scans. Hot partitions
//     are acceptable here because message-queue intentionally serializes
//     each queue through one owner anyway (cluster routing).
//   - SK = "msg#<enqueuedAtMs>#<id>" makes pending-load FIFO-ish (DDB
//     returns SK in lex order; zero-padded enqueuedAtMs preserves time
//     ordering across the int range; trailing id breaks ties for messages
//     enqueued in the same ms).
//   - "config" SK sorts before "msg#" (since 'c' < 'm'), so a Query that
//     reads everything from the partition returns config first — handy
//     for hydration.
//   - GSI not required for Phase 1: per-queue ops only need PK Query;
//     listing queues is a small Scan (acceptable at the queue cardinality
//     this service targets, typically < 1000 queues).
//
// TTL:
//   - Field name `ttl` (unix epoch seconds), enabled at table-creation
//     time. Set to `enqueuedAtMs/1000 + message_retention_period_seconds`
//     per message; queue config rows have no TTL.
//   - DDB TTL has up to 48h lag in deletion; durable-side cleanup is
//     thus best-effort. In-memory retention sweeping (RetentionSweeper)
//     continues to run alongside for tight retention windows.
//
// ACTIVATION:
//   MESSAGE_QUEUE_STORE=ddb            <- pick this adapter
//   MESSAGE_QUEUE_TABLE=mq-messages    <- table name (default "mq-messages")
//   DYNAMODB_ENDPOINT=http://localhost:8000  <- ddb-local
//   AWS_REGION=us-east-1               <- default
//
// PHASE-1 NON-GOALS (deferred):
//   - Lease state persistence (Phase 2: visibility-to-DDB).
//   - DLQ rows (Phase 3: DLQ-on-DDB).
//   - Per-message conditional writes for at-most-once dedup (out of scope;
//     dedup already lives in QueueInstance via InMemoryDedupStore).
// =============================================================================

import {
  CreateTableCommand,
  DescribeTableCommand,
  DynamoDBClient,
  ResourceInUseException,
  ResourceNotFoundException,
  UpdateTimeToLiveCommand,
} from '@aws-sdk/client-dynamodb';
import {
  BatchWriteCommand,
  DeleteCommand,
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  QueryCommand,
  ScanCommand,
} from '@aws-sdk/lib-dynamodb';
import type { Envelope } from 'distributed-core/messaging-queue';
import type { BatchWriteCommandInput, QueryCommandOutput, ScanCommandOutput } from '@aws-sdk/lib-dynamodb';
import logger from '../logger.js';
import type { QueueConfiguration } from '../types/index.js';
import type { MessageStore } from './MessageStore.js';

const CONFIG_SK = 'config';
const MSG_SK_PREFIX = 'msg#';
/** Width chosen to fit Number.MAX_SAFE_INTEGER (16 digits). */
const TS_PAD = 16;
/** Resends of unprocessed batch writes; backoff totals about 1.6 s. */
const BATCH_WRITE_RETRIES = 6;
type BatchRequests = NonNullable<BatchWriteCommandInput['RequestItems']>[string];

export interface DdbMessageStoreOptions {
  /** Table name. Defaults to `MESSAGE_QUEUE_TABLE` env var or "mq-messages". */
  tableName?: string;
  /** DDB endpoint override (for ddb-local). Defaults to `DYNAMODB_ENDPOINT`. */
  endpoint?: string;
  /** AWS region. Defaults to `AWS_REGION` or "us-east-1". */
  region?: string;
  /**
   * If true, attempt to create the table on init() if missing. Defaults
   * to true in dev (when endpoint is set), false otherwise. Production
   * deployments should pre-provision the table via IaC.
   */
  autoCreateTable?: boolean;
  /** Inject a client (test seam). */
  clientOverride?: DynamoDBClient;
}

export class DdbMessageStore implements MessageStore {
  private readonly tableName: string;
  private readonly endpoint?: string;
  private readonly region: string;
  private readonly autoCreateTable: boolean;
  private readonly clientOverride?: DynamoDBClient;
  private docClient!: DynamoDBDocumentClient;
  private rawClient!: DynamoDBClient;

  constructor(opts: DdbMessageStoreOptions = {}) {
    this.tableName =
      opts.tableName ?? process.env.MESSAGE_QUEUE_TABLE ?? 'mq-messages';
    this.endpoint = opts.endpoint ?? process.env.DYNAMODB_ENDPOINT;
    this.region = opts.region ?? process.env.AWS_REGION ?? 'us-east-1';
    this.autoCreateTable = opts.autoCreateTable ?? Boolean(this.endpoint);
    this.clientOverride = opts.clientOverride;
  }

  async init(): Promise<void> {
    if (this.clientOverride) {
      this.rawClient = this.clientOverride;
    } else {
      const clientOpts: ConstructorParameters<typeof DynamoDBClient>[0] = {
        region: this.region,
      };
      if (this.endpoint) {
        clientOpts.endpoint = this.endpoint;
        clientOpts.credentials = { accessKeyId: 'test', secretAccessKey: 'test' };
      }
      this.rawClient = new DynamoDBClient(clientOpts);
    }
    this.docClient = DynamoDBDocumentClient.from(this.rawClient, {
      marshallOptions: { removeUndefinedValues: true, convertClassInstanceToMap: false },
    });

    if (this.autoCreateTable) {
      await this.ensureTable();
    } else {
      // Just verify the table exists; throw otherwise.
      await this.rawClient.send(new DescribeTableCommand({ TableName: this.tableName }));
    }
    logger.info(
      { table: this.tableName, endpoint: this.endpoint, region: this.region },
      'DdbMessageStore initialized',
    );
  }

  async checkReady(): Promise<void> {
    const result = await this.rawClient.send(
      new DescribeTableCommand({ TableName: this.tableName }),
      { abortSignal: AbortSignal.timeout(1500) },
    );
    if (result.Table?.TableStatus !== 'ACTIVE') throw new Error('Queue storage table is not active');
  }

  async shutdown(): Promise<void> {
    try {
      this.rawClient?.destroy();
    } catch {
      // ignore
    }
  }

  private async ensureTable(): Promise<void> {
    try {
      await this.rawClient.send(new DescribeTableCommand({ TableName: this.tableName }));
      return;
    } catch (err) {
      if (!(err instanceof ResourceNotFoundException)) {
        throw err;
      }
    }
    try {
      await this.rawClient.send(
        new CreateTableCommand({
          TableName: this.tableName,
          AttributeDefinitions: [
            { AttributeName: 'pk', AttributeType: 'S' },
            { AttributeName: 'sk', AttributeType: 'S' },
          ],
          KeySchema: [
            { AttributeName: 'pk', KeyType: 'HASH' },
            { AttributeName: 'sk', KeyType: 'RANGE' },
          ],
          BillingMode: 'PAY_PER_REQUEST',
        }),
      );
    } catch (err) {
      if (!(err instanceof ResourceInUseException)) {
        throw err;
      }
    }
    // Wait until ACTIVE (ddb-local is usually immediate).
    for (let i = 0; i < 30; i++) {
      try {
        const desc = await this.rawClient.send(
          new DescribeTableCommand({ TableName: this.tableName }),
        );
        if (desc.Table?.TableStatus === 'ACTIVE') break;
      } catch {
        // ignore
      }
      await new Promise((r) => setTimeout(r, 100));
    }
    // Best-effort TTL config. ddb-local supports the API but does not
    // actually expire items; AWS will.
    try {
      await this.rawClient.send(
        new UpdateTimeToLiveCommand({
          TableName: this.tableName,
          TimeToLiveSpecification: { Enabled: true, AttributeName: 'ttl' },
        }),
      );
    } catch (err) {
      logger.debug({ err }, 'TTL update failed (non-fatal)');
    }
  }

  // ---- key helpers --------------------------------------------------------

  private pk(queueName: string): string {
    return `queue#${queueName}`;
  }

  private msgSkLookup(enqueuedAtMs: number, envelopeId: string): string {
    return `${MSG_SK_PREFIX}${String(enqueuedAtMs).padStart(TS_PAD, '0')}#${envelopeId}`;
  }

  /**
   * One BatchWriteItem of at most 25 requests. DynamoDB answers 200 and lists
   * throttled requests in `UnprocessedItems`; resend those, and fail when some
   * are still refused so the caller never acknowledges an unstored message.
   */
  private async batchWrite(requests: BatchRequests): Promise<void> {
    let pending = requests;
    for (let attempt = 0; ; attempt++) {
      const out = await this.docClient.send(
        new BatchWriteCommand({ RequestItems: { [this.tableName]: pending } }),
      );
      pending = out?.UnprocessedItems?.[this.tableName] ?? [];
      if (pending.length === 0) return;
      if (attempt >= BATCH_WRITE_RETRIES) {
        throw new Error(`Queue storage left ${pending.length} write(s) unprocessed after ${attempt + 1} attempts`);
      }
      await new Promise((r) => setTimeout(r, 25 * 2 ** attempt));
    }
  }

  // ---- queue config -------------------------------------------------------

  async putQueueConfig(config: QueueConfiguration): Promise<void> {
    await this.docClient.send(
      new PutCommand({
        TableName: this.tableName,
        Item: {
          pk: this.pk(config.queue_name),
          sk: CONFIG_SK,
          config: this.serializeConfig(config),
          updatedAt: Date.now(),
        },
      }),
    );
  }

  async getQueueConfig(queueName: string): Promise<QueueConfiguration | null> {
    const out = await this.docClient.send(
      new GetCommand({
        TableName: this.tableName,
        Key: { pk: this.pk(queueName), sk: CONFIG_SK },
      }),
    );
    if (!out.Item) return null;
    return this.deserializeConfig(out.Item.config);
  }

  async listQueueNames(): Promise<string[]> {
    const names: string[] = [];
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const out: ScanCommandOutput = await this.docClient.send(
        new ScanCommand({
          TableName: this.tableName,
          FilterExpression: 'sk = :cfg',
          ExpressionAttributeValues: { ':cfg': CONFIG_SK },
          ProjectionExpression: 'pk',
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      for (const item of out.Items ?? []) {
        const pk = item.pk as string;
        if (pk?.startsWith('queue#')) {
          names.push(pk.slice('queue#'.length));
        }
      }
      exclusiveStartKey = out.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return names;
  }

  async deleteQueue(queueName: string): Promise<void> {
    // Delete every item under the queue's partition: config + messages.
    const pk = this.pk(queueName);
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const out: QueryCommandOutput = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': pk },
          ProjectionExpression: 'pk, sk',
          ExclusiveStartKey: exclusiveStartKey,
        }),
      )
      const items: Array<{ pk: string; sk: string }> = (out.Items ?? []).map((it) => ({ pk: it.pk as string, sk: it.sk as string }));
      // BatchWrite up to 25 deletes at a time.
      for (let i = 0; i < items.length; i += 25) {
        const chunk = items.slice(i, i + 25);
        await this.batchWrite(chunk.map((it) => ({
          DeleteRequest: { Key: { pk: it.pk, sk: it.sk } },
        })));
      }
      exclusiveStartKey = out.LastEvaluatedKey;
    } while (exclusiveStartKey);
  }

  // ---- message bodies -----------------------------------------------------

  async putMessage(queueName: string, envelope: Envelope<unknown>): Promise<void> {
    const item = this.envelopeToItem(queueName, envelope);
    await this.docClient.send(
      new PutCommand({ TableName: this.tableName, Item: item }),
    );
  }

  async putMessageBatch(
    queueName: string,
    envelopes: ReadonlyArray<Envelope<unknown>>,
  ): Promise<void> {
    if (envelopes.length === 0) return;
    // BatchWriteItem caps at 25 per request.
    for (let i = 0; i < envelopes.length; i += 25) {
      const chunk = envelopes.slice(i, i + 25);
      await this.batchWrite(chunk.map((env) => ({
        PutRequest: { Item: this.envelopeToItem(queueName, env) },
      })));
    }
  }

  async deleteMessage(queueName: string, envelopeId: string, enqueuedAtMs?: number): Promise<void> {
    const pk = this.pk(queueName);
    if (enqueuedAtMs !== undefined) {
      await this.docClient.send(
        new DeleteCommand({
          TableName: this.tableName,
          Key: { pk, sk: this.msgSkLookup(enqueuedAtMs, envelopeId) },
        }),
      );
      return;
    }
    // Without the send time the sort key is unknown: search the queue by the
    // "id" attribute. A page is cut at 1 MB read BEFORE the filter, so an
    // empty page does not mean the row is absent.
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const out: QueryCommandOutput = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk AND begins_with(sk, :prefix)',
          FilterExpression: 'id = :id',
          ExpressionAttributeValues: {
            ':pk': pk,
            ':prefix': MSG_SK_PREFIX,
            ':id': envelopeId,
          },
          ProjectionExpression: 'pk, sk',
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      const items = out.Items ?? [];
      for (const it of items) {
        await this.docClient.send(
          new DeleteCommand({
            TableName: this.tableName,
            Key: { pk: it.pk as string, sk: it.sk as string },
          }),
        );
      }
      if (items.length > 0) return;
      exclusiveStartKey = out.LastEvaluatedKey;
    } while (exclusiveStartKey);
  }

  async loadPending(queueName: string): Promise<Envelope<unknown>[]> {
    const pk = this.pk(queueName);
    const out: Envelope<unknown>[] = [];
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp: QueryCommandOutput = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk AND begins_with(sk, :prefix)',
          ExpressionAttributeValues: { ':pk': pk, ':prefix': MSG_SK_PREFIX },
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      for (const item of resp.Items ?? []) {
        out.push(this.itemToEnvelope(item));
      }
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return out;
  }

  async approximateMessageCount(queueName: string): Promise<number> {
    const pk = this.pk(queueName);
    let count = 0;
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const resp: any = await this.docClient.send(
        new QueryCommand({
          TableName: this.tableName,
          KeyConditionExpression: 'pk = :pk AND begins_with(sk, :prefix)',
          ExpressionAttributeValues: { ':pk': pk, ':prefix': MSG_SK_PREFIX },
          Select: 'COUNT',
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      count += resp.Count ?? 0;
      exclusiveStartKey = resp.LastEvaluatedKey;
    } while (exclusiveStartKey);
    return count;
  }

  // ---- marshalling --------------------------------------------------------

  private serializeConfig(config: QueueConfiguration): unknown {
    // QueueConfiguration is plain JSON-shaped; pass through.
    return JSON.parse(JSON.stringify(config));
  }

  private deserializeConfig(raw: unknown): QueueConfiguration {
    return raw as QueueConfiguration;
  }

  private envelopeToItem(queueName: string, envelope: Envelope<unknown>): Record<string, unknown> {
    const enqueuedAtMs = envelope.enqueuedAtMs ?? Date.now();
    const queueConfigRetentionMs = 14 * 24 * 60 * 60 * 1000; // best-effort 14d default
    const ttl = Math.floor((enqueuedAtMs + queueConfigRetentionMs) / 1000);
    return {
      pk: this.pk(queueName),
      sk: this.msgSkLookup(enqueuedAtMs, envelope.id),
      id: envelope.id,
      enqueuedAtMs,
      // Serialize envelope as a plain JSON string to avoid DDB shape
      // surprises with nested objects (e.g. Buffer attributes, undefined
      // values that DDB rejects without removeUndefinedValues).
      envelope: JSON.stringify(envelope),
      ttl,
    };
  }

  private itemToEnvelope(item: Record<string, unknown>): Envelope<unknown> {
    const raw = item.envelope as string;
    return JSON.parse(raw) as Envelope<unknown>;
  }
}

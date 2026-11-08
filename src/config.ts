// Configuration module with environment variable support and defaults

import { parseEnvNumber } from 'distributed-core';
import {
  parseReplicationPairs,
  type ReplicationPair,
} from './services/CrossDCReplication.js';

export interface AppConfig {
  port: number;
  host: string;
  logLevel: string;
  corsOrigins: string[];
  maxMessageSize: number;
  defaultVisibilityTimeout: number;
  defaultRetentionPeriod: number;
  metricsEnabled: boolean;
  quotaEnabled: boolean;
  defaultSendRateLimit?: number;
  defaultReceiveRateLimit?: number;
  globalSendRateLimit?: number;
  globalReceiveRateLimit?: number;
  globalAdminRateLimit?: number;
  /** Queue ACL enforcement. On when AUTH_ENABLED=true or MQ_ADMIN_TOKEN is set. */
  authEnabled: boolean;
  /** Operator token for ACL administration (MQ_ADMIN_TOKEN, from a Secret). */
  adminToken?: string;
  consumerGroupPartitions: number;
  /**
   * Phase 5 (wave3-mq-7): when true, the publish path will look up the
   * event in event-catalog and apply the per-event validationMode.
   * Default: true — set SCHEMA_VALIDATION_ENABLED=false to disable (e.g. in testing environments).
   */
  schemaValidationEnabled: boolean;
  /** Base URL of event-catalog. Default `http://localhost:3010`. */
  eventCatalogUrl: string;
  /**
   * Phase 3 (hub#1011): cross-DC replication pairs. Parsed from the
   * `REPLICATION_PAIRS` env var (JSON array of pair descriptors); empty
   * when unset. Pairs are instantiated as `CrossDCReplicationService`
   * instances at boot and started/stopped via `/admin/replication/*`.
   */
  replicationPairs: ReplicationPair[];
  /**
   * Phase 5.5 (hub#1015): Redis pub/sub URL for cross-pod WebSocket
   * fan-out. When unset, the WebSocket service runs purely in-process
   * (unchanged behavior). When set (e.g. `redis://redis:6379/0`),
   * peers publish/subscribe on `mq:ws:queue:<queueName>` so a send
   * landing on pod B can wake WS subscribers on pod A.
   */
  redisUrl?: string;
}

function parseArray(value: string | undefined, defaultValue: string[]): string[] {
  if (!value) return defaultValue;
  return value.split(',').map((s) => s.trim());
}

/** `insecure` comes from the host's single read of INSECURE_DEV_MODE; library code never reads it. */
export interface LoadConfigOptions { insecure?: boolean }

export function loadConfig(options: LoadConfigOptions = {}): AppConfig {
  const insecure = options.insecure === true;
  const adminToken = process.env.MQ_ADMIN_TOKEN?.trim() || undefined;
  return {
    port: parseEnvNumber('PORT', 3000),
    host: process.env.HOST || '127.0.0.1',
    logLevel: process.env.LOG_LEVEL || 'info',
    corsOrigins: parseArray(process.env.CORS_ORIGINS, insecure ? ['*'] : []),
    maxMessageSize: parseEnvNumber('MAX_MESSAGE_SIZE', 262144), // 256 KB
    defaultVisibilityTimeout: parseEnvNumber('DEFAULT_VISIBILITY_TIMEOUT', 30),
    defaultRetentionPeriod: parseEnvNumber('DEFAULT_RETENTION_PERIOD', 345600), // 4 days
    metricsEnabled: process.env.METRICS_ENABLED !== 'false',
    quotaEnabled: process.env.QUOTA_ENABLED === 'true',
    defaultSendRateLimit: process.env.DEFAULT_SEND_RATE_LIMIT
      ? parseEnvNumber('DEFAULT_SEND_RATE_LIMIT', 100)
      : undefined,
    defaultReceiveRateLimit: process.env.DEFAULT_RECEIVE_RATE_LIMIT
      ? parseEnvNumber('DEFAULT_RECEIVE_RATE_LIMIT', 100)
      : undefined,
    globalSendRateLimit: process.env.GLOBAL_SEND_RATE_LIMIT
      ? parseEnvNumber('GLOBAL_SEND_RATE_LIMIT', 1000)
      : undefined,
    globalReceiveRateLimit: process.env.GLOBAL_RECEIVE_RATE_LIMIT
      ? parseEnvNumber('GLOBAL_RECEIVE_RATE_LIMIT', 1000)
      : undefined,
    globalAdminRateLimit: process.env.GLOBAL_ADMIN_RATE_LIMIT
      ? parseEnvNumber('GLOBAL_ADMIN_RATE_LIMIT', 100)
      : undefined,
    authEnabled: !insecure || process.env.AUTH_ENABLED === 'true' || Boolean(adminToken),
    adminToken,
    consumerGroupPartitions: parseEnvNumber('CONSUMER_GROUP_PARTITIONS', 10),
    schemaValidationEnabled: process.env.SCHEMA_VALIDATION_ENABLED !== 'false',
    eventCatalogUrl: process.env.EVENT_CATALOG_URL || 'http://localhost:3010',
    replicationPairs: parseReplicationPairs(process.env.REPLICATION_PAIRS),
    redisUrl: process.env.REDIS_URL || undefined,
  };
}

// Configuration module with environment variable support and defaults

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
  authEnabled: boolean;
  consumerGroupPartitions: number;
  cluster?: ClusterConfig;
  /**
   * Phase 5 (wave3-mq-7): when true, the publish path will look up the
   * event in event-catalog and apply the per-event validationMode.
   * Default false — publish path is byte-identical to pre-Phase-5.
   */
  schemaValidationEnabled: boolean;
  /** Base URL of event-catalog. Default `http://localhost:3010`. */
  eventCatalogUrl: string;
}

export interface ClusterConfig {
  nodeId: string;
  seedNodes: string[];
  clusterBasePort: number;
  clusterTransport: 'tcp' | 'ws';
  replicationFactor: number;
  enabled: boolean;
  /**
   * When set, ClusterManager wires Redis-backed pubsub for cross-node
   * application-level fan-out. Falls back to in-memory pubsub when absent
   * (safe for single-node and test deployments).
   * Source: REDIS_URL env var.
   */
  redisUrl?: string;
  tls?: {
    enabled: boolean;
    cert?: string;
    key?: string;
    ca?: string;
  };
}

function parseArray(value: string | undefined, defaultValue: string[]): string[] {
  if (!value) return defaultValue;
  return value.split(',').map((s) => s.trim());
}

function parseNumber(value: string | undefined, defaultValue: number): number {
  if (!value) return defaultValue;
  const parsed = parseInt(value, 10);
  return isNaN(parsed) ? defaultValue : parsed;
}

function parseClusterConfig(): ClusterConfig | undefined {
  const enabled = process.env.CLUSTER_ENABLED === 'true';
  if (!enabled) {
    return undefined;
  }

  const tlsEnabled = process.env.CLUSTER_TLS_ENABLED === 'true';

  return {
    nodeId: process.env.NODE_ID || `node-${Date.now()}`,
    seedNodes: parseArray(process.env.SEED_NODES, []),
    clusterBasePort: parseNumber(process.env.CLUSTER_BASE_PORT, 9090),
    clusterTransport: (process.env.CLUSTER_TRANSPORT as 'tcp' | 'ws') || 'tcp',
    replicationFactor: parseNumber(process.env.REPLICATION_FACTOR, 3),
    enabled: true,
    redisUrl: process.env.REDIS_URL || undefined,
    tls: tlsEnabled ? {
      enabled: true,
      cert: process.env.CLUSTER_TLS_CERT,
      key: process.env.CLUSTER_TLS_KEY,
      ca: process.env.CLUSTER_TLS_CA,
    } : undefined,
  };
}

export function loadConfig(): AppConfig {
  return {
    port: parseNumber(process.env.PORT, 3000),
    host: process.env.HOST || '0.0.0.0',
    logLevel: process.env.LOG_LEVEL || 'info',
    corsOrigins: parseArray(process.env.CORS_ORIGINS, ['*']),
    maxMessageSize: parseNumber(process.env.MAX_MESSAGE_SIZE, 262144), // 256 KB
    defaultVisibilityTimeout: parseNumber(process.env.DEFAULT_VISIBILITY_TIMEOUT, 30),
    defaultRetentionPeriod: parseNumber(process.env.DEFAULT_RETENTION_PERIOD, 345600), // 4 days
    metricsEnabled: process.env.METRICS_ENABLED !== 'false',
    quotaEnabled: process.env.QUOTA_ENABLED === 'true',
    defaultSendRateLimit: process.env.DEFAULT_SEND_RATE_LIMIT
      ? parseNumber(process.env.DEFAULT_SEND_RATE_LIMIT, 100)
      : undefined,
    defaultReceiveRateLimit: process.env.DEFAULT_RECEIVE_RATE_LIMIT
      ? parseNumber(process.env.DEFAULT_RECEIVE_RATE_LIMIT, 100)
      : undefined,
    globalSendRateLimit: process.env.GLOBAL_SEND_RATE_LIMIT
      ? parseNumber(process.env.GLOBAL_SEND_RATE_LIMIT, 1000)
      : undefined,
    globalReceiveRateLimit: process.env.GLOBAL_RECEIVE_RATE_LIMIT
      ? parseNumber(process.env.GLOBAL_RECEIVE_RATE_LIMIT, 1000)
      : undefined,
    globalAdminRateLimit: process.env.GLOBAL_ADMIN_RATE_LIMIT
      ? parseNumber(process.env.GLOBAL_ADMIN_RATE_LIMIT, 100)
      : undefined,
    authEnabled: process.env.AUTH_ENABLED === 'true',
    consumerGroupPartitions: parseNumber(process.env.CONSUMER_GROUP_PARTITIONS, 10),
    cluster: parseClusterConfig(),
    schemaValidationEnabled: process.env.SCHEMA_VALIDATION_ENABLED === 'true',
    eventCatalogUrl: process.env.EVENT_CATALOG_URL || 'http://localhost:3010',
  };
}

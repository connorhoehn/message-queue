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
  authEnabled: boolean;
  consumerGroupPartitions: number;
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
    authEnabled: process.env.AUTH_ENABLED === 'true',
    consumerGroupPartitions: parseNumber(process.env.CONSUMER_GROUP_PARTITIONS, 10),
  };
}

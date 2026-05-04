import { loadConfig } from '../config.js';

describe('config', () => {
  const originalEnv = process.env;

  beforeEach(() => {
    // Reset env to clean state
    process.env = { ...originalEnv };
    // Clear any config-related vars
    delete process.env.PORT;
    delete process.env.HOST;
    delete process.env.LOG_LEVEL;
    delete process.env.CORS_ORIGINS;
    delete process.env.MAX_MESSAGE_SIZE;
    delete process.env.DEFAULT_VISIBILITY_TIMEOUT;
    delete process.env.DEFAULT_RETENTION_PERIOD;
    delete process.env.METRICS_ENABLED;
    delete process.env.QUOTA_ENABLED;
    delete process.env.DEFAULT_SEND_RATE_LIMIT;
    delete process.env.DEFAULT_RECEIVE_RATE_LIMIT;
    delete process.env.AUTH_ENABLED;
    delete process.env.CONSUMER_GROUP_PARTITIONS;
    delete process.env.CLUSTER_ENABLED;
  });

  afterEach(() => {
    process.env = originalEnv;
  });

  describe('defaults', () => {
    it('should return correct defaults when no env vars set', () => {
      const config = loadConfig();

      expect(config.port).toBe(3000);
      expect(config.host).toBe('0.0.0.0');
      expect(config.logLevel).toBe('info');
      expect(config.corsOrigins).toEqual(['*']);
      expect(config.maxMessageSize).toBe(262144);
      expect(config.defaultVisibilityTimeout).toBe(30);
      expect(config.defaultRetentionPeriod).toBe(345600);
      expect(config.metricsEnabled).toBe(true);
      expect(config.quotaEnabled).toBe(false);
      expect(config.authEnabled).toBe(false);
      expect(config.consumerGroupPartitions).toBe(10);
      expect(config.cluster).toBeUndefined();
    });
  });

  describe('env var overrides', () => {
    it('should override port from PORT env var', () => {
      process.env.PORT = '8080';
      const config = loadConfig();
      expect(config.port).toBe(8080);
    });

    it('should override host from HOST env var', () => {
      process.env.HOST = '127.0.0.1';
      const config = loadConfig();
      expect(config.host).toBe('127.0.0.1');
    });

    it('should override log level from LOG_LEVEL env var', () => {
      process.env.LOG_LEVEL = 'debug';
      const config = loadConfig();
      expect(config.logLevel).toBe('debug');
    });

    it('should override maxMessageSize from MAX_MESSAGE_SIZE env var', () => {
      process.env.MAX_MESSAGE_SIZE = '524288';
      const config = loadConfig();
      expect(config.maxMessageSize).toBe(524288);
    });

    it('should override consumerGroupPartitions from CONSUMER_GROUP_PARTITIONS', () => {
      process.env.CONSUMER_GROUP_PARTITIONS = '20';
      const config = loadConfig();
      expect(config.consumerGroupPartitions).toBe(20);
    });
  });

  describe('parseNumber', () => {
    it('should parse valid number strings', () => {
      process.env.PORT = '4000';
      const config = loadConfig();
      expect(config.port).toBe(4000);
    });

    it('should return default for invalid number strings', () => {
      process.env.PORT = 'not-a-number';
      const config = loadConfig();
      expect(config.port).toBe(3000); // default
    });

    it('should return default for empty string', () => {
      process.env.PORT = '';
      const config = loadConfig();
      expect(config.port).toBe(3000);
    });
  });

  describe('parseArray', () => {
    it('should split on commas and trim whitespace', () => {
      process.env.CORS_ORIGINS = 'http://localhost:3000, https://example.com , http://app.local';
      const config = loadConfig();
      expect(config.corsOrigins).toEqual([
        'http://localhost:3000',
        'https://example.com',
        'http://app.local',
      ]);
    });

    it('should return single-element array for non-comma value', () => {
      process.env.CORS_ORIGINS = 'http://localhost:3000';
      const config = loadConfig();
      expect(config.corsOrigins).toEqual(['http://localhost:3000']);
    });

    it('should return default for empty string', () => {
      process.env.CORS_ORIGINS = '';
      const config = loadConfig();
      expect(config.corsOrigins).toEqual(['*']);
    });
  });

  describe('boolean parsing', () => {
    it('should parse METRICS_ENABLED as true', () => {
      process.env.METRICS_ENABLED = 'true';
      const config = loadConfig();
      expect(config.metricsEnabled).toBe(true);
    });

    it('should parse METRICS_ENABLED as false', () => {
      process.env.METRICS_ENABLED = 'false';
      const config = loadConfig();
      expect(config.metricsEnabled).toBe(false);
    });

    it('should parse QUOTA_ENABLED as true', () => {
      process.env.QUOTA_ENABLED = 'true';
      const config = loadConfig();
      expect(config.quotaEnabled).toBe(true);
    });

    it('should parse AUTH_ENABLED as true', () => {
      process.env.AUTH_ENABLED = 'true';
      const config = loadConfig();
      expect(config.authEnabled).toBe(true);
    });

    it('should treat non-true values as false for initially-false fields', () => {
      process.env.QUOTA_ENABLED = 'yes'; // Default is false
      const config = loadConfig();
      expect(config.quotaEnabled).toBe(false); // 'yes' != 'true', stays false
    });
  });

  describe('optional fields', () => {
    it('should leave rate limits undefined when not set', () => {
      const config = loadConfig();
      expect(config.defaultSendRateLimit).toBeUndefined();
      expect(config.defaultReceiveRateLimit).toBeUndefined();
    });

    it('should set rate limits when env vars provided', () => {
      process.env.DEFAULT_SEND_RATE_LIMIT = '100';
      process.env.DEFAULT_RECEIVE_RATE_LIMIT = '200';
      const config = loadConfig();
      expect(config.defaultSendRateLimit).toBe(100);
      expect(config.defaultReceiveRateLimit).toBe(200);
    });
  });

  describe('cluster config', () => {
    it('should be undefined when CLUSTER_ENABLED is false', () => {
      process.env.CLUSTER_ENABLED = 'false';
      const config = loadConfig();
      expect(config.cluster).toBeUndefined();
    });

    it('should be undefined when CLUSTER_ENABLED is not set', () => {
      const config = loadConfig();
      expect(config.cluster).toBeUndefined();
    });

    it('should parse cluster config when CLUSTER_ENABLED is true', () => {
      process.env.CLUSTER_ENABLED = 'true';
      process.env.NODE_ID = 'test-node-1';
      process.env.SEED_NODES = 'node-1:9090,node-2:9090';
      process.env.CLUSTER_BASE_PORT = '9090';
      process.env.CLUSTER_TRANSPORT = 'tcp';
      process.env.RAFT_DATA_DIR = '/data/raft';
      process.env.RAFT_SNAPSHOT_THRESHOLD = '5000';
      process.env.REPLICATION_FACTOR = '3';

      const config = loadConfig();

      expect(config.cluster).toBeDefined();
      expect(config.cluster!.enabled).toBe(true);
      expect(config.cluster!.nodeId).toBe('test-node-1');
      expect(config.cluster!.seedNodes).toEqual(['node-1:9090', 'node-2:9090']);
      expect(config.cluster!.clusterBasePort).toBe(9090);
      expect(config.cluster!.clusterTransport).toBe('tcp');
      expect(config.cluster!.raftDataDir).toBe('/data/raft');
      expect(config.cluster!.raftSnapshotThreshold).toBe(5000);
      expect(config.cluster!.replicationFactor).toBe(3);
    });

    it('should use defaults for cluster config when not provided', () => {
      process.env.CLUSTER_ENABLED = 'true';

      const config = loadConfig();

      expect(config.cluster).toBeDefined();
      expect(config.cluster!.nodeId).toMatch(/^node-\d+$/); // Generated node ID
      expect(config.cluster!.seedNodes).toEqual([]);
      expect(config.cluster!.clusterBasePort).toBe(9090);
      expect(config.cluster!.clusterTransport).toBe('tcp');
      expect(config.cluster!.raftDataDir).toBe('./data/raft');
      expect(config.cluster!.raftSnapshotThreshold).toBe(1000);
      expect(config.cluster!.replicationFactor).toBe(3);
    });
  });
});

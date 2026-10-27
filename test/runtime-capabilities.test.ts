import { describe, expect, it } from '@jest/globals';
import { spawn } from 'node:child_process';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { RuntimeCapabilityError } from '@connorhoehn/service-runtime/capabilities';
import { assertQueueRuntime, queueStorageCapabilities } from '../src/runtime/capabilities.js';

describe('queue runtime capability preflight', () => {
  it('requires an explicit delivery table and keeps unfinished v2 guarantees unavailable', () => {
    expect(() => assertQueueRuntime({ MESSAGE_QUEUE_STORE: 'ddb-v2' })).toThrow(/MESSAGE_QUEUE_DELIVERY_TABLE/);
    expect(assertQueueRuntime({ MESSAGE_QUEUE_STORE: 'ddb-v2', MESSAGE_QUEUE_DELIVERY_TABLE: 'test-delivery' })).toMatchObject({ store: 'ddb-v2', profile: 'local-ephemeral' });
    expect(assertQueueRuntime({ MESSAGE_QUEUE_STORE: 'ddb-v2', MESSAGE_QUEUE_DELIVERY_TABLE: 'test-delivery', MESSAGE_QUEUE_PROFILE: 'durable-single' }))
      .toMatchObject({ store: 'ddb-v2', profile: 'durable-single', replicas: 1 });
    expect(assertQueueRuntime({ NODE_ENV: 'production', MESSAGE_QUEUE_STORE: 'ddb-v2', MESSAGE_QUEUE_DELIVERY_TABLE: 'test-delivery', MESSAGE_QUEUE_PROFILE: 'durable-single' }))
      .toMatchObject({ profile: 'durable-single' });
  });

  it('accepts replicated ddb-v2 only with a replica count that agrees with the profile', () => {
    const v2 = { MESSAGE_QUEUE_STORE: 'ddb-v2', MESSAGE_QUEUE_DELIVERY_TABLE: 'test-delivery' };
    expect(assertQueueRuntime({ ...v2, MESSAGE_QUEUE_PROFILE: 'durable-replicated' }))
      .toMatchObject({ store: 'ddb-v2', profile: 'durable-replicated', replicas: 2 });
    expect(assertQueueRuntime({ ...v2, NODE_ENV: 'production', MESSAGE_QUEUE_PROFILE: 'durable-replicated', MESSAGE_QUEUE_REPLICAS: '3' }))
      .toMatchObject({ profile: 'durable-replicated', replicas: 3 });
    expect(queueStorageCapabilities('ddb-v2')).toContain('shared-delivery');
    expect(() => assertQueueRuntime({ ...v2, MESSAGE_QUEUE_PROFILE: 'durable-replicated', MESSAGE_QUEUE_REPLICAS: '1' }))
      .toThrow(/replica-count|MESSAGE_QUEUE_PROFILE/);
    expect(() => assertQueueRuntime({ ...v2, MESSAGE_QUEUE_PROFILE: 'durable-single', MESSAGE_QUEUE_REPLICAS: '2' }))
      .toThrow(RuntimeCapabilityError);
  });
  it('preserves explicit local ephemeral operation and canonical storage aliases', () => {
    expect(assertQueueRuntime({})).toMatchObject({ profile: 'local-ephemeral', replicas: 1, store: 'memory' });
    expect(assertQueueRuntime({ MESSAGE_QUEUE_STORE: 'DynamoDB' })).toMatchObject({ store: 'ddb', profile: 'local-ephemeral' });
  });

  it.each(['memory', 'ddb'])('does not mistake %s for durable delivery', store => {
    expect(queueStorageCapabilities(store as 'memory' | 'ddb')).not.toContain('persistent-delivery');
    try {
      assertQueueRuntime({ MESSAGE_QUEUE_STORE: store, MESSAGE_QUEUE_PROFILE: 'durable-single' });
      throw new Error('accepted unsupported profile');
    } catch (error) {
      expect(error).toBeInstanceOf(RuntimeCapabilityError);
      expect((error as RuntimeCapabilityError).issues.map(issue => issue.capability)).toEqual([
        'persistent-delivery', 'atomic-claim', 'fenced-receipts', 'durable-scheduling', 'durable-redrive', 'durable-subscriptions',
      ]);
    }
  });

  it('does not infer replication safety from a DDB endpoint or replica count', () => {
    expect(() => assertQueueRuntime({ MESSAGE_QUEUE_STORE: 'ddb', MESSAGE_QUEUE_REPLICAS: '2' }))
      .toThrow(RuntimeCapabilityError);
    expect(() => assertQueueRuntime({ MESSAGE_QUEUE_STORE: 'ddb', MESSAGE_QUEUE_PROFILE: 'durable-replicated' }))
      .toThrow(/shared-delivery/);
  });

  it('requires production to select a profile with actual durable guarantees', () => {
    expect(() => assertQueueRuntime({ NODE_ENV: 'production' })).toThrow(/MESSAGE_QUEUE_PROFILE/);
    expect(() => assertQueueRuntime({ NODE_ENV: 'production', MESSAGE_QUEUE_PROFILE: 'local-ephemeral' })).toThrow(/persistent-delivery/);
  });

  it('collects malformed selectors without echoing supplied values', () => {
    const secret = 'https://user:secret@database';
    try {
      assertQueueRuntime({ MESSAGE_QUEUE_STORE: secret, MESSAGE_QUEUE_REPLICAS: secret, MESSAGE_QUEUE_PROFILE: secret });
      throw new Error('accepted invalid selectors');
    } catch (error) {
      expect(error).toBeInstanceOf(RuntimeCapabilityError);
      expect((error as RuntimeCapabilityError).issues.map(issue => issue.path)).toEqual([
        'MESSAGE_QUEUE_PROFILE', 'MESSAGE_QUEUE_REPLICAS', 'MESSAGE_QUEUE_STORE',
      ]);
      expect(String(error)).not.toContain(secret);
    }
  });

  it('rejects unsupported production startup before any storage request', async () => {
    let requests = 0;
    const endpoint = createServer((_req, res) => { requests++; res.writeHead(500); res.end(); });
    await new Promise<void>(resolve => endpoint.listen(0, '127.0.0.1', resolve));
    try {
      const child = spawn(process.execPath, ['dist/server/index.js'], { env: {
        PATH: process.env.PATH, NODE_ENV: 'production', LOG_LEVEL: 'error',
        MESSAGE_QUEUE_PROFILE: 'durable-replicated', MESSAGE_QUEUE_STORE: 'ddb',
        MQ_SERVICE_AUTH_SECRET: 'fixture-only', MQ_SERVICE_AUTH_ALLOWED_SERVICES: 'test',
        DYNAMODB_ENDPOINT: `http://127.0.0.1:${(endpoint.address() as AddressInfo).port}`,
        AWS_ACCESS_KEY_ID: 'test', AWS_SECRET_ACCESS_KEY: 'test', AWS_REGION: 'us-east-1', AWS_EC2_METADATA_DISABLED: 'true',
      }, stdio: ['ignore', 'pipe', 'pipe'] });
      let output = '';
      child.stdout.on('data', chunk => { output += String(chunk); });
      child.stderr.on('data', chunk => { output += String(chunk); });
      const timer = setTimeout(() => child.kill('SIGKILL'), 5000);
      const code = await new Promise<number | null>((resolve, reject) => {
        child.once('error', reject); child.once('exit', resolve);
      }).finally(() => clearTimeout(timer));
      expect(code).toBe(1);
      expect(output).toContain('RuntimeCapabilityError');
      expect(output).toContain('shared-delivery');
      expect(requests).toBe(0);
    } finally {
      endpoint.closeAllConnections();
      await new Promise<void>(resolve => endpoint.close(() => resolve()));
    }
  }, 10_000);
});

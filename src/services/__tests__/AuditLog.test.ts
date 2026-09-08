// Unit tests for AuditLog service.
//
// AuditLog moved to an async store-backed API in commit adcad98
// (`feat(audit): P5.4 — durable audit log + first real producer`):
// `log()` stays sync (fire-and-forget on the microtask queue), but
// `getEntries`, `getCount`, and `clear` return Promises. Tests await
// those + call `flush()` after a `log()` to observe the persisted
// entry deterministically.

import { jest } from '@jest/globals';
import { AuditLog } from '../AuditLog.js';
import type { AuditStore, AuditEntry } from '../../storage/AuditStore.js';
import type { MetricsPort } from '../MetricsPort.js';

describe('AuditLog', () => {
  let auditLog: AuditLog;

  beforeEach(() => {
    auditLog = new AuditLog();
  });

  afterEach(async () => {
    await auditLog.clear();
  });

  it('should log entries with timestamps', async () => {
    const beforeTimestamp = new Date().toISOString();

    auditLog.log({
      client_id: 'client-1',
      operation: 'CREATE_QUEUE',
      target_resource: 'test-queue',
    });

    await auditLog.flush();
    const afterTimestamp = new Date().toISOString();
    const entries = await auditLog.getEntries();

    expect(entries).toHaveLength(1);
    expect(entries[0].client_id).toBe('client-1');
    expect(entries[0].operation).toBe('CREATE_QUEUE');
    expect(entries[0].target_resource).toBe('test-queue');
    expect(entries[0].timestamp).toMatch(/^\d{4}-\d{2}-\d{2}T/);
    expect(entries[0].timestamp >= beforeTimestamp).toBe(true);
    expect(entries[0].timestamp <= afterTimestamp).toBe(true);
  });

  it('should enforce maxEntries limit and rotate oldest entries', async () => {
    const smallLog = new AuditLog({ maxEntries: 5 });

    // Add 7 entries
    for (let i = 1; i <= 7; i++) {
      smallLog.log({
        client_id: `client-${i}`,
        operation: 'TEST_OP',
        target_resource: `resource-${i}`,
      });
    }

    await smallLog.flush();

    // Should only keep the last 5 entries
    const entries = await smallLog.getEntries(10);
    expect(entries).toHaveLength(5);

    // Should have entries 3-7 (oldest 1-2 dropped)
    expect(entries[0].client_id).toBe('client-7'); // Most recent first
    expect(entries[1].client_id).toBe('client-6');
    expect(entries[2].client_id).toBe('client-5');
    expect(entries[3].client_id).toBe('client-4');
    expect(entries[4].client_id).toBe('client-3');
  });

  it('should respect limit parameter in getEntries', async () => {
    // Add 10 entries
    for (let i = 1; i <= 10; i++) {
      auditLog.log({
        client_id: `client-${i}`,
        operation: 'TEST_OP',
        target_resource: `resource-${i}`,
      });
    }

    await auditLog.flush();
    const entries = await auditLog.getEntries(3);
    expect(entries).toHaveLength(3);

    // Should return 3 most recent entries in reverse chronological order
    expect(entries[0].client_id).toBe('client-10');
    expect(entries[1].client_id).toBe('client-9');
    expect(entries[2].client_id).toBe('client-8');
  });

  it('should respect offset parameter in getEntries for pagination', async () => {
    // Add 10 entries
    for (let i = 1; i <= 10; i++) {
      auditLog.log({
        client_id: `client-${i}`,
        operation: 'TEST_OP',
        target_resource: `resource-${i}`,
      });
    }

    await auditLog.flush();

    // Skip the 3 most recent, get next 3
    const entries = await auditLog.getEntries(3, 3);
    expect(entries).toHaveLength(3);

    // Should return entries 7, 6, 5 (skipping 10, 9, 8)
    expect(entries[0].client_id).toBe('client-7');
    expect(entries[1].client_id).toBe('client-6');
    expect(entries[2].client_id).toBe('client-5');
  });

  it('should handle offset beyond available entries', async () => {
    auditLog.log({
      client_id: 'client-1',
      operation: 'TEST_OP',
      target_resource: 'resource-1',
    });

    await auditLog.flush();

    // Offset of 10 when only 1 entry exists
    const entries = await auditLog.getEntries(10, 10);
    expect(entries).toHaveLength(0);
  });

  it('should return correct count via getCount', async () => {
    expect(await auditLog.getCount()).toBe(0);

    auditLog.log({
      client_id: 'client-1',
      operation: 'TEST_OP',
      target_resource: 'resource-1',
    });
    await auditLog.flush();
    expect(await auditLog.getCount()).toBe(1);

    auditLog.log({
      client_id: 'client-2',
      operation: 'TEST_OP',
      target_resource: 'resource-2',
    });
    await auditLog.flush();
    expect(await auditLog.getCount()).toBe(2);
  });

  it('should clear all entries via clear', async () => {
    // Add entries
    for (let i = 1; i <= 5; i++) {
      auditLog.log({
        client_id: `client-${i}`,
        operation: 'TEST_OP',
        target_resource: `resource-${i}`,
      });
    }

    await auditLog.flush();
    expect(await auditLog.getCount()).toBe(5);

    await auditLog.clear();

    expect(await auditLog.getCount()).toBe(0);
    expect(await auditLog.getEntries()).toHaveLength(0);
  });

  it('should store old_value and new_value when provided', async () => {
    auditLog.log({
      client_id: 'client-1',
      operation: 'UPDATE_QUEUE',
      target_resource: 'test-queue',
      old_value: { visibility_timeout: 30 },
      new_value: { visibility_timeout: 60 },
    });

    await auditLog.flush();
    const entries = await auditLog.getEntries();
    expect(entries[0].old_value).toEqual({ visibility_timeout: 30 });
    expect(entries[0].new_value).toEqual({ visibility_timeout: 60 });
  });

  // hub#1294 — verify the MetricsPort-injection contract introduced when
  // AuditLog stopped importing api/metrics directly.
  describe('metrics port (hub#1294)', () => {
    function makeFakeMetrics(): MetricsPort & {
      entries: jest.Mock;
      failures: jest.Mock;
    } {
      const entries = jest.fn();
      const failures = jest.fn();
      return {
        entries,
        failures,
        incrementAuditEntries: entries as any,
        incrementAuditFailures: failures as any,
        incrementRedriveTotal: jest.fn() as any,
        incrementBackpressureEmitted: jest.fn() as any,
      };
    }

    it('bumps the injected port on successful put (operation prefix used as resource label)', async () => {
      const metrics = makeFakeMetrics();
      const log = new AuditLog({ metrics });
      log.log({ client_id: 'c', operation: 'quota:set', target_resource: 'client-A' });
      await log.flush();
      // Allow the .then chain to drain
      await new Promise((r) => setImmediate(r));
      expect(metrics.entries).toHaveBeenCalledWith('quota:set', 'quota');
      expect(metrics.failures).not.toHaveBeenCalled();
    });

    it('bumps the failure counter when the store rejects', async () => {
      const metrics = makeFakeMetrics();
      const failingStore: AuditStore = {
        init: async () => {},
        shutdown: async () => {},
        put: async (_e: AuditEntry) => {
          throw new Error('boom');
        },
        list: async () => [],
        count: async () => 0,
        clear: async () => {},
      };
      const log = new AuditLog({ store: failingStore, metrics });
      log.log({ client_id: 'c', operation: 'queue.created', target_resource: 'q' });
      await log.flush();
      await new Promise((r) => setImmediate(r));
      expect(metrics.failures).toHaveBeenCalledWith('queue.created', 'store_error');
      expect(metrics.entries).not.toHaveBeenCalled();
    });
  });

  it('should return entries in reverse chronological order (most recent first)', async () => {
    // Add entries with artificial delay to ensure timestamp ordering
    for (let i = 1; i <= 5; i++) {
      auditLog.log({
        client_id: `client-${i}`,
        operation: 'TEST_OP',
        target_resource: `resource-${i}`,
      });
    }

    await auditLog.flush();
    const entries = await auditLog.getEntries();

    // Most recent (5) should be first
    expect(entries[0].client_id).toBe('client-5');
    expect(entries[4].client_id).toBe('client-1');

    // Timestamps should be in descending order
    for (let i = 0; i < entries.length - 1; i++) {
      expect(entries[i].timestamp >= entries[i + 1].timestamp).toBe(true);
    }
  });
});

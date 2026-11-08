// P5 Phase 2 — per-queue audit trail integration tests.
//
// Covers:
//   1. Enqueue → audit record written with operation='enqueue'
//   2. Receive  → audit record written with operation='dequeue'
//   3. Audit write failure does NOT break enqueue (main op succeeds)
//   4. GET /queues/:id/audit returns records sorted newest-first
//   5. depth_exceeded: quota rejection writes audit record

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import {
  queueAuditLog,
  QueueAuditLog,
  InMemoryQueueAuditStore,
} from '../../src/services/QueueAuditLog.js';
import type { Application } from 'express';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Drain the microtask queue so fire-and-forget audit writes complete. */
async function flushAudit(): Promise<void> {
  await queueAuditLog.flush();
  // One extra setImmediate ensures the void-promise resolved on Node micro tick.
  await new Promise<void>((resolve) => setImmediate(resolve));
}

// ---------------------------------------------------------------------------
// Suite
// ---------------------------------------------------------------------------

describe('P5 Phase 2 — per-queue audit trail', () => {
  let app: Application;
  let queueService: QueueService;

  beforeEach(async () => {
    await queueAuditLog.clear();
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  afterEach(async () => {
    await queueService.shutdown(2000);
  });

  // -------------------------------------------------------------------------
  // 1. Enqueue writes audit record
  // -------------------------------------------------------------------------

  it('enqueue → audit record with operation=enqueue', async () => {
    await queueService.createQueue({
      queue_name: 'audit-enqueue-q',
      configuration: {},
    });

    const res = await queueService.sendMessage({
      queue_name: 'audit-enqueue-q',
      message_body: 'hello',
    });

    await flushAudit();

    const records = await queueAuditLog.list('audit-enqueue-q');
    expect(records.length).toBeGreaterThanOrEqual(1);
    const enqueueRecord = records.find((r) => r.operation === 'enqueue');
    expect(enqueueRecord).toBeDefined();
    expect(enqueueRecord!.queueId).toBe('audit-enqueue-q');
    expect(enqueueRecord!.messageId).toBe(res.message_id);
    expect(enqueueRecord!.timestamp).toMatch(/^\d{4}-\d{2}-\d{2}T/);
    expect(enqueueRecord!.ttl).toBeGreaterThan(Math.floor(Date.now() / 1000));
  });

  // -------------------------------------------------------------------------
  // 2. Receive writes audit record
  // -------------------------------------------------------------------------

  it('receive → audit record with operation=dequeue', async () => {
    await queueService.createQueue({
      queue_name: 'audit-dequeue-q',
      configuration: {},
    });
    const sent = await queueService.sendMessage({
      queue_name: 'audit-dequeue-q',
      message_body: 'payload',
    });
    // Clear so only the dequeue record is inspected below.
    await flushAudit();
    await queueAuditLog.clear();

    await queueService.receiveMessage({
      queue_name: 'audit-dequeue-q',
      max_number_of_messages: 1,
    });

    await flushAudit();

    const records = await queueAuditLog.list('audit-dequeue-q');
    expect(records.length).toBeGreaterThanOrEqual(1);
    const dequeueRecord = records.find((r) => r.operation === 'dequeue');
    expect(dequeueRecord).toBeDefined();
    expect(dequeueRecord!.messageId).toBe(sent.message_id);
  });

  // -------------------------------------------------------------------------
  // 3. Audit write failure does NOT break enqueue
  // -------------------------------------------------------------------------

  it('audit write failure does not break enqueue (main op succeeds)', async () => {
    // Create a store whose append always rejects.
    let appendCalled = false;
    const failingStore = new InMemoryQueueAuditStore();
    const originalAppend = failingStore.append.bind(failingStore);
    // Override append to always throw.
    (failingStore as unknown as { append: (r: unknown) => Promise<void> }).append = async (_r) => {
      appendCalled = true;
      throw new Error('DDB unavailable — simulated audit failure');
    };

    await queueService.createQueue({
      queue_name: 'audit-fault-q',
      configuration: {},
    });

    // Monkey-patch the module-level singleton store for this test only.
    const originalStore = (queueAuditLog as unknown as { store: unknown }).store;
    (queueAuditLog as unknown as { store: unknown }).store = failingStore;

    let sendResult: { message_id: string } | undefined;
    await expect(
      queueService.sendMessage({
        queue_name: 'audit-fault-q',
        message_body: 'must-succeed',
      }).then((r) => {
        sendResult = r;
        return r;
      }),
    ).resolves.toBeDefined();

    // Main operation succeeded despite the audit failure.
    expect(sendResult?.message_id).toBeDefined();

    // Give the fire-and-forget chain a tick to run and log the error.
    await flushAudit();
    expect(appendCalled).toBe(true);

    // Restore original store.
    (queueAuditLog as unknown as { store: unknown }).store = originalStore;
    void originalAppend; // suppress unused-var lint
  });

  // -------------------------------------------------------------------------
  // 4. GET /queues/:id/audit returns records newest-first
  // -------------------------------------------------------------------------

  it('GET /queues/:id/audit returns records sorted newest-first', async () => {
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: 'audit-http-q', configuration: {} })
      .expect(201);

    // Send three messages.
    for (let i = 0; i < 3; i++) {
      await request(app)
        .post('/api/v1/queues/audit-http-q/messages')
        .send({ message_body: `msg-${i}` })
        .expect(201);
    }

    await flushAudit();

    const res = await request(app)
      .get('/api/v1/queues/audit-http-q/audit?limit=10')
      .expect(200);

    expect(Array.isArray(res.body.records)).toBe(true);
    const enqueueRecords = (res.body.records as Array<{ operation: string; timestamp: string }>).filter(
      (r) => r.operation === 'enqueue',
    );
    expect(enqueueRecords.length).toBe(3);

    // Verify newest-first ordering.
    for (let i = 0; i < enqueueRecords.length - 1; i++) {
      expect(enqueueRecords[i].timestamp >= enqueueRecords[i + 1].timestamp).toBe(true);
    }
  });

  // -------------------------------------------------------------------------
  // 5. depth_exceeded rejection writes audit record
  // -------------------------------------------------------------------------

  it('depth_exceeded rejection writes audit record with operation=depth_exceeded', async () => {
    await queueService.createQueue({
      queue_name: 'audit-depth-q',
      configuration: { max_depth: 2 },
    });

    // Fill to cap.
    await queueService.sendMessage({ queue_name: 'audit-depth-q', message_body: 'a' });
    await queueService.sendMessage({ queue_name: 'audit-depth-q', message_body: 'b' });

    // Trigger depth_exceeded.
    await expect(
      queueService.sendMessage({ queue_name: 'audit-depth-q', message_body: 'overflow' }),
    ).rejects.toThrow();

    await flushAudit();

    const records = await queueAuditLog.list('audit-depth-q');
    const depthRecord = records.find((r) => r.operation === 'depth_exceeded');
    expect(depthRecord).toBeDefined();
    expect(depthRecord!.queueId).toBe('audit-depth-q');
    expect(depthRecord!.depth).toBe(2);
  });

  // -------------------------------------------------------------------------
  // 6. GET /queues/:id/audit respects limit param
  // -------------------------------------------------------------------------

  it('GET /queues/:id/audit respects limit param', async () => {
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: 'audit-limit-q', configuration: {} })
      .expect(201);

    for (let i = 0; i < 5; i++) {
      await request(app)
        .post('/api/v1/queues/audit-limit-q/messages')
        .send({ message_body: `m-${i}` })
        .expect(201);
    }

    await flushAudit();

    const res = await request(app)
      .get('/api/v1/queues/audit-limit-q/audit?limit=2')
      .expect(200);

    expect(res.body.records).toHaveLength(2);
  });
});

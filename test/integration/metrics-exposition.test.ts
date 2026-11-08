// Metrics exposition integration tests.
//
// Verifies that operational metrics are correctly incremented by their
// respective code paths and exposed at GET /metrics in Prometheus text format.
//
// Covered:
//   - mq_backpressure_emitted_total — increments on every 429 response
//   - mq_audit_entries_total — increments on successful audit log writes
//   - mq_audit_failures_total — increments when an audit store.put throws
//   - mq_redrive_total — increments after a redrive operation
//   - mq_consumer_group_active_members — gauge updated on join/leave
//   - mq_consumer_group_committed_offset — gauge updated on commitOffset

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import { queueAuditLog, QueueAuditLog, InMemoryQueueAuditStore } from '../../src/services/QueueAuditLog.js';
import { auditLog, AuditLog } from '../../src/services/AuditLog.js';
import { metricsCollector } from '../../src/api/metrics.js';
import { consumerGroupManager } from '../../src/services/ConsumerGroupManager.js';
import type { Application } from 'express';

/** Drain the microtask queue so fire-and-forget audit writes complete. */
async function flushAudit(): Promise<void> {
  await queueAuditLog.flush();
  await new Promise<void>((resolve) => setImmediate(resolve));
}

async function flushAdminAudit(): Promise<void> {
  await auditLog.flush();
  await new Promise<void>((resolve) => setImmediate(resolve));
}

// ---------------------------------------------------------------------------
// Suite
// ---------------------------------------------------------------------------

describe('Metrics exposition — operational metrics at /metrics', () => {
  let app: Application;
  let queueService: QueueService;

  beforeEach(async () => {
    // Reset shared singletons so counters start at zero for each test.
    await queueAuditLog.clear();
    // Swap out collector to get a clean slate (re-use existing instance via reset).
    (metricsCollector as any).metrics = {
      messagesSent: 0,
      messagesReceived: 0,
      messagesDeleted: 0,
      messagesInFlight: 0,
      messagesSentToDlq: 0,
      queuesCreated: 0,
      queuesDeleted: 0,
      consumerGroupRebalances: 0,
      messagesCompressed: 0,
      compressionRatio: 0,
      delayedMessagesPromoted: 0,
      delayedSweeperErrors: 0,
      apiRequests: new Map(),
      apiErrors: new Map(),
      wsConnectionsActive: 0,
      wsSubscriptionsActive: 0,
      wsAcks: 0,
      wsMessagesPushed: 0,
      dlqRouted: new Map(),
      consumerGroupRebalanceByGroup: new Map(),
      backpressureEmitted: new Map(),
      quotaThrottled: new Map(),
      auditEntries: new Map(),
      auditFailures: new Map(),
      redriveTotal: new Map(),
      consumerGroupActiveMembers: new Map(),
      consumerGroupCommittedOffset: new Map(),
      wsSubscribersByQueue: new Map(),
      messageProcessingDuration: { bucketCounts: new Array(12).fill(0), sum: 0, count: 0 },
    };
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  afterEach(async () => {
    await queueService.shutdown(2000);
  });

  // -------------------------------------------------------------------------
  // mq_backpressure_emitted_total
  // -------------------------------------------------------------------------

  it('mq_backpressure_emitted_total increments on every 429 backpressure response', async () => {
    await queueService.createQueue({
      queue_name: 'metrics-bp',
      configuration: { backpressure_threshold: 1 },
    });
    // Fill to threshold.
    await request(app)
      .post('/api/v1/queues/metrics-bp/messages')
      .send({ message_body: 'fill' })
      .expect(201);

    // Two 429s → counter should be 2.
    await request(app)
      .post('/api/v1/queues/metrics-bp/messages')
      .send({ message_body: 'throttled-1' })
      .expect(429);
    await request(app)
      .post('/api/v1/queues/metrics-bp/messages')
      .send({ message_body: 'throttled-2' })
      .expect(429);

    const res = await request(app).get('/metrics').expect(200);
    expect(res.text).toMatch(/# TYPE mq_backpressure_emitted_total counter/);
    expect(res.text).toMatch(/mq_backpressure_emitted_total\{queue="metrics-bp"\} 2/);
  });

  // -------------------------------------------------------------------------
  // mq_audit_entries_total — queue audit path (QueueAuditLog)
  // -------------------------------------------------------------------------

  it('mq_audit_entries_total increments after enqueue audit log write', async () => {
    await queueService.createQueue({
      queue_name: 'metrics-audit',
      configuration: {},
    });
    await request(app)
      .post('/api/v1/queues/metrics-audit/messages')
      .send({ message_body: 'hello' })
      .expect(201);

    await flushAudit();

    const res = await request(app).get('/metrics').expect(200);
    expect(res.text).toMatch(/# TYPE mq_audit_entries_total counter/);
    // enqueue operation should have been counted under resource=queue.
    expect(res.text).toMatch(/mq_audit_entries_total\{action="enqueue",resource="queue"\}/);
  });

  // -------------------------------------------------------------------------
  // mq_audit_failures_total — injected failing store
  // -------------------------------------------------------------------------

  it('mq_audit_failures_total increments when audit store.put throws', async () => {
    // Replace the queue audit log's store with one that always fails.
    const failingStore = new InMemoryQueueAuditStore();
    const originalAppend = failingStore.append.bind(failingStore);
    failingStore.append = async (_rec) => {
      throw new Error('injected store failure');
    };

    // Wire the failing store into a fresh QueueAuditLog instance by
    // temporarily replacing the module-level singleton's store via a
    // spy on the private field.  We access the field through bracket
    // notation to avoid a TS error.
    const failingLog = new QueueAuditLog({ store: failingStore });
    // Trigger a write directly.
    failingLog.append({
      queueId: 'test-queue',
      operation: 'enqueue',
      timestamp: new Date().toISOString(),
    });

    // Allow the async rejection to be processed.
    await new Promise<void>((resolve) => setImmediate(resolve));

    const res = await request(app).get('/metrics').expect(200);
    expect(res.text).toMatch(/# TYPE mq_audit_failures_total counter/);
    expect(res.text).toMatch(/mq_audit_failures_total\{action="enqueue",reason="store_error"\} 1/);
  });

  // -------------------------------------------------------------------------
  // mq_redrive_total
  // -------------------------------------------------------------------------

  it('mq_redrive_total increments with outcome=success after a redrive operation', async () => {
    // Create source and target queues.
    await queueService.createQueue({ queue_name: 'src-q', configuration: {} });
    await queueService.createQueue({ queue_name: 'dst-q', configuration: {} });

    // Enqueue a message into the source queue directly.
    await queueService.sendMessage({
      queue_name: 'src-q',
      message_body: 'to-redrive',
    });

    // Redrive from src to dst.
    await queueService.redriveMessages({
      source_queue_name: 'src-q',
      target_queue_name: 'dst-q',
      max_messages: 1,
    });

    const res = await request(app).get('/metrics').expect(200);
    expect(res.text).toMatch(/# TYPE mq_redrive_total counter/);
    expect(res.text).toMatch(/mq_redrive_total\{queue="src-q",outcome="success"\} 1/);
  });

  // -------------------------------------------------------------------------
  // mq_consumer_group_active_members (gauge)
  // -------------------------------------------------------------------------

  it('mq_consumer_group_active_members gauge reflects join and leave', async () => {
    const groupId = 'metrics-cg';

    // Join two consumers.
    await consumerGroupManager.joinGroup(groupId, 'consumer-1');
    await consumerGroupManager.joinGroup(groupId, 'consumer-2');

    const afterJoin = await request(app).get('/metrics').expect(200);
    expect(afterJoin.text).toMatch(/# TYPE mq_consumer_group_active_members gauge/);
    expect(afterJoin.text).toMatch(
      new RegExp(`mq_consumer_group_active_members\\{group="${groupId}"\\} 2`),
    );

    // Leave one consumer.
    await consumerGroupManager.leaveGroup(groupId, 'consumer-1');

    const afterLeave = await request(app).get('/metrics').expect(200);
    expect(afterLeave.text).toMatch(
      new RegExp(`mq_consumer_group_active_members\\{group="${groupId}"\\} 1`),
    );
  });

  // -------------------------------------------------------------------------
  // mq_consumer_group_committed_offset (gauge)
  // -------------------------------------------------------------------------

  it('mq_consumer_group_committed_offset gauge is updated on commitOffset', async () => {
    const groupId = 'metrics-offset-cg';
    await consumerGroupManager.joinGroup(groupId, 'consumer-a');

    // Commit offset for partition 0.
    await consumerGroupManager.commitOffset(groupId, 0, 42);

    const res = await request(app).get('/metrics').expect(200);
    expect(res.text).toMatch(/# TYPE mq_consumer_group_committed_offset gauge/);
    expect(res.text).toMatch(
      new RegExp(`mq_consumer_group_committed_offset\\{group="${groupId}",queue="0"\\} 42`),
    );
  });

  // -------------------------------------------------------------------------
  // mq_websocket_subscribers (gauge) — populated by WebSocketService on
  // subscribe/unsubscribe/disconnect. The metric is admin-UI consumed; we
  // exercise the toPrometheus emission directly here without standing up a
  // real websocket client.
  // -------------------------------------------------------------------------

  it('mq_websocket_subscribers gauge emits per-queue subscriber count', async () => {
    metricsCollector.setWsSubscribersForQueue('ws-queue-a', 3);
    metricsCollector.setWsSubscribersForQueue('ws-queue-b', 1);

    const res = await request(app).get('/metrics').expect(200);
    expect(res.text).toMatch(/# TYPE mq_websocket_subscribers gauge/);
    expect(res.text).toMatch(/mq_websocket_subscribers\{queue="ws-queue-a"\} 3/);
    expect(res.text).toMatch(/mq_websocket_subscribers\{queue="ws-queue-b"\} 1/);

    // Drop to zero — series remains visible (operators want to see the
    // drop, not silently lose the label).
    metricsCollector.setWsSubscribersForQueue('ws-queue-a', 0);
    const res2 = await request(app).get('/metrics').expect(200);
    expect(res2.text).toMatch(/mq_websocket_subscribers\{queue="ws-queue-a"\} 0/);
  });
});

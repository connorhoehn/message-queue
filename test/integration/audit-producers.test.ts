// P5.4 backfill — audit producers for queue lifecycle, schema, ACL, redrive.
//
// Verifies:
//   - queue.created (POST /queues and PUT /queues/:name created path)
//   - queue.deleted  (DELETE /queues/:name)
//   - queue.attributes.changed  (PATCH /queues/:name/attributes)
//   - queue.purged   (POST /queues/:name/purge)
//   - schema.set     (PUT /queues/:name/schema)
//   - schema.removed (DELETE /queues/:name/schema)
//   - acl.set        (PUT /admin/acls/:queueName)
//   - acl.removed    (DELETE /admin/acls/:queueName)
//   - dlq.redrive    (POST /queues/:name/redrive)
//   - audit failure does NOT block the operation

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';
import { auditLog } from '../../src/services/AuditLog.js';
import type { Application } from 'express';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Settle the microtask queue so fire-and-forget audit writes complete. */
async function flushAudit(): Promise<void> {
  await auditLog.flush();
  await new Promise<void>((resolve) => setImmediate(resolve));
}

async function getAuditEntries(app: Application) {
  const res = await request(app).get('/api/v1/admin/audit?limit=200').expect(200);
  return res.body.entries as Array<{
    operation: string;
    target_resource: string;
    client_id: string;
    old_value?: unknown;
    new_value?: unknown;
    timestamp: string;
  }>;
}

// ---------------------------------------------------------------------------
// Suite
// ---------------------------------------------------------------------------

describe('P5.4 backfill — audit producers', () => {
  let app: Application;
  let queueService: QueueService;

  beforeEach(async () => {
    await auditLog.clear();
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  afterEach(async () => {
    await queueService.shutdown(2000);
  });

  // -------------------------------------------------------------------------
  // queue.created — POST /queues
  // -------------------------------------------------------------------------

  it('POST /queues → emits queue.created', async () => {
    await request(app)
      .post('/api/v1/queues')
      .set('X-Client-ID', 'admin-test')
      .send({ queue_name: 'audit-create-q', configuration: {} })
      .expect(201);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find((e) => e.operation === 'queue.created');
    expect(entry).toBeDefined();
    expect(entry!.target_resource).toBe('queue=audit-create-q');
    expect(entry!.client_id).toBe('admin-test');
  });

  // -------------------------------------------------------------------------
  // queue.created — PUT /queues/:name (created path)
  // -------------------------------------------------------------------------

  it('PUT /queues/:name (created) → emits queue.created', async () => {
    await request(app)
      .put('/api/v1/queues/audit-put-q')
      .set('X-Client-ID', 'admin-put')
      .send({ configuration: {} })
      .expect(201);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find(
      (e) => e.operation === 'queue.created' && e.target_resource === 'queue=audit-put-q',
    );
    expect(entry).toBeDefined();
    expect(entry!.client_id).toBe('admin-put');
  });

  // -------------------------------------------------------------------------
  // queue.deleted — DELETE /queues/:name
  // -------------------------------------------------------------------------

  it('DELETE /queues/:name → emits queue.deleted', async () => {
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: 'audit-delete-q', configuration: {} })
      .expect(201);
    await auditLog.clear(); // isolate

    await request(app)
      .delete('/api/v1/queues/audit-delete-q')
      .set('X-Client-ID', 'admin-del')
      .expect(200);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find((e) => e.operation === 'queue.deleted');
    expect(entry).toBeDefined();
    expect(entry!.target_resource).toBe('queue=audit-delete-q');
    expect(entry!.client_id).toBe('admin-del');
  });

  // -------------------------------------------------------------------------
  // queue.attributes.changed — PATCH /queues/:name/attributes
  // -------------------------------------------------------------------------

  it('PATCH /queues/:name/attributes → emits queue.attributes.changed', async () => {
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: 'audit-attr-q', configuration: {} })
      .expect(201);
    await auditLog.clear();

    await request(app)
      .patch('/api/v1/queues/audit-attr-q/attributes')
      .set('X-Client-ID', 'admin-attr')
      .send({ visibility_timeout: 30 })
      .expect(200);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find((e) => e.operation === 'queue.attributes.changed');
    expect(entry).toBeDefined();
    expect(entry!.target_resource).toBe('queue=audit-attr-q');
    expect(entry!.client_id).toBe('admin-attr');
    expect((entry!.new_value as Record<string, unknown>).visibility_timeout).toBe(30);
  });

  // -------------------------------------------------------------------------
  // queue.purged — POST /queues/:name/purge
  // -------------------------------------------------------------------------

  it('POST /queues/:name/purge → emits queue.purged', async () => {
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: 'audit-purge-q', configuration: {} })
      .expect(201);
    await auditLog.clear();

    await request(app)
      .post('/api/v1/queues/audit-purge-q/purge')
      .set('X-Client-ID', 'admin-purge')
      .expect(200);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find((e) => e.operation === 'queue.purged');
    expect(entry).toBeDefined();
    expect(entry!.target_resource).toBe('queue=audit-purge-q');
    expect(entry!.client_id).toBe('admin-purge');
  });

  // -------------------------------------------------------------------------
  // schema.set — PUT /queues/:name/schema
  // -------------------------------------------------------------------------

  it('PUT /queues/:name/schema → emits schema.set', async () => {
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: 'audit-schema-q', configuration: {} })
      .expect(201);
    await auditLog.clear();

    const schema = { type: 'object', properties: { msg: { type: 'string' } } };
    await request(app)
      .put('/api/v1/queues/audit-schema-q/schema?enforce=true')
      .set('X-Client-ID', 'admin-schema')
      .send(schema)
      .expect(200);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find((e) => e.operation === 'schema.set');
    expect(entry).toBeDefined();
    expect(entry!.target_resource).toBe('queue=audit-schema-q');
    expect(entry!.client_id).toBe('admin-schema');
    expect((entry!.new_value as Record<string, unknown>).enforce).toBe(true);
  });

  // -------------------------------------------------------------------------
  // schema.removed — DELETE /queues/:name/schema
  // -------------------------------------------------------------------------

  it('DELETE /queues/:name/schema → emits schema.removed', async () => {
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: 'audit-schema-del-q', configuration: {} })
      .expect(201);
    await request(app)
      .put('/api/v1/queues/audit-schema-del-q/schema')
      .send({ type: 'object' })
      .expect(200);
    await auditLog.clear();

    await request(app)
      .delete('/api/v1/queues/audit-schema-del-q/schema')
      .set('X-Client-ID', 'admin-schema-del')
      .expect(200);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find((e) => e.operation === 'schema.removed');
    expect(entry).toBeDefined();
    expect(entry!.target_resource).toBe('queue=audit-schema-del-q');
    expect(entry!.client_id).toBe('admin-schema-del');
  });

  // -------------------------------------------------------------------------
  // acl.set — PUT /admin/acls/:queueName
  // -------------------------------------------------------------------------

  it('PUT /admin/acls/:queueName → emits acl.set', async () => {
    await request(app)
      .put('/api/v1/admin/acls/audit-acl-q')
      .set('X-Client-ID', 'admin-acl')
      .send({ allowSend: ['client-A'], allowReceive: ['client-A'], allowAdmin: [] })
      .expect(200);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find((e) => e.operation === 'acl.set');
    expect(entry).toBeDefined();
    expect(entry!.target_resource).toBe('queue=audit-acl-q');
    expect(entry!.client_id).toBe('admin-acl');
    // The audit trail records permission counts, never the tokens.
    expect(entry!.new_value).toEqual({ allowSendCount: 1, allowReceiveCount: 1, allowAdminCount: 0 });
    expect(JSON.stringify(entry)).not.toContain('client-A');
  });

  // -------------------------------------------------------------------------
  // acl.removed — DELETE /admin/acls/:queueName
  // -------------------------------------------------------------------------

  it('DELETE /admin/acls/:queueName → emits acl.removed', async () => {
    await request(app)
      .put('/api/v1/admin/acls/audit-acl-del-q')
      .send({ allowSend: ['client-B'], allowReceive: [], allowAdmin: [] })
      .expect(200);
    await auditLog.clear();

    await request(app)
      .delete('/api/v1/admin/acls/audit-acl-del-q')
      .set('X-Client-ID', 'admin-acl-del')
      .expect(200);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find((e) => e.operation === 'acl.removed');
    expect(entry).toBeDefined();
    expect(entry!.target_resource).toBe('queue=audit-acl-del-q');
    expect(entry!.client_id).toBe('admin-acl-del');
  });

  // -------------------------------------------------------------------------
  // dlq.redrive — POST /queues/:name/redrive
  // -------------------------------------------------------------------------

  it('POST /queues/:name/redrive → emits dlq.redrive', async () => {
    // Create source + target queues.
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: 'audit-src-q', configuration: {} })
      .expect(201);
    await request(app)
      .post('/api/v1/queues')
      .send({ queue_name: 'audit-tgt-q', configuration: {} })
      .expect(201);
    await auditLog.clear();

    await request(app)
      .post('/api/v1/queues/audit-src-q/redrive')
      .set('X-Client-ID', 'admin-redrive')
      .send({ target_queue_name: 'audit-tgt-q' })
      .expect(200);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find((e) => e.operation === 'dlq.redrive');
    expect(entry).toBeDefined();
    expect(entry!.target_resource).toBe('queue=audit-src-q');
    expect(entry!.client_id).toBe('admin-redrive');
    expect((entry!.new_value as Record<string, unknown>).target_queue_name).toBe('audit-tgt-q');
  });

  // -------------------------------------------------------------------------
  // Resilience: audit failure does not block the operation
  // -------------------------------------------------------------------------

  it('audit failure does not block queue creation', async () => {
    // Patch the singleton store to always throw on put.
    const store = (auditLog as unknown as { store: { put: (...a: unknown[]) => Promise<void> } }).store;
    const originalPut = store.put.bind(store);
    store.put = async () => {
      throw new Error('simulated audit backend failure');
    };

    try {
      const res = await request(app)
        .post('/api/v1/queues')
        .send({ queue_name: 'audit-fault-q', configuration: {} });

      expect(res.status).toBe(201);
    } finally {
      store.put = originalPut;
    }
  });

  // -------------------------------------------------------------------------
  // Actor fallback: x-api-key header used when x-client-id absent
  // -------------------------------------------------------------------------

  it('uses x-api-key as actor when x-client-id absent', async () => {
    await request(app)
      .post('/api/v1/queues')
      .set('X-Api-Key', 'my-api-key')
      .send({ queue_name: 'audit-apikey-q', configuration: {} })
      .expect(201);

    await flushAudit();

    const entries = await getAuditEntries(app);
    const entry = entries.find(
      (e) => e.operation === 'queue.created' && e.target_resource === 'queue=audit-apikey-q',
    );
    expect(entry).toBeDefined();
    expect(entry!.client_id).toBe('my-api-key');
  });
});

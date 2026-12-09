import { afterEach, describe, expect, it, jest } from '@jest/globals';
import { createServer, type Server, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { HttpMessageQueue, MessageQueueError } from '../dist/client/index.cjs';
import { verifyServiceRequest } from '@connorhoehn/service-runtime/signing';

let server: Server | undefined;
afterEach(async () => {
  if (server) {
    server.closeAllConnections();
    await new Promise<void>(resolve => server!.close(() => resolve()));
    server = undefined;
  }
});

async function fixture(handler: (req: IncomingMessage, res: ServerResponse, body: string) => void): Promise<string> {
  server = createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += String(chunk);
    handler(req, res, body);
  });
  await new Promise<void>(resolve => server!.listen(0, '127.0.0.1', resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

describe('owner HTTP client at a real HTTP boundary', () => {
  it('signs exact bytes and preserves FIFO, scoped receive and rotated receipts', async () => {
    const seen: Array<{ method: string; target: string; body: unknown; auth: boolean }> = [];
    const baseUrl = await fixture((req, res, body) => {
      const method = req.method!;
      const target = req.url!;
      const auth = verifyServiceRequest(req.headers['x-service-auth'] as string, { method, target, body },
        { secret: 'test-secret', allowedServices: ['client'], audience: 'message-queue' }).ok;
      seen.push({ method, target, body: body ? JSON.parse(body) : undefined, auth });
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify(method === 'PUT' ? { status: 'created' }
        : target.endsWith('/receive') ? { messages: [{ message_id: 'm', receipt_handle: 'r', body: 'hello', approximate_receive_count: 2 }] }
          : method === 'PATCH' ? { success: true, new_receipt_handle: 'r-next' }
            : method === 'DELETE' ? { success: true } : { message_id: 'm' }));
    });
    const client = new HttpMessageQueue({ baseUrl, serviceId: 'client', secret: 'test-secret' });
    await client.ensureQueue({ name: 'q:jobs', fifo: true, visibilityTimeoutSeconds: 60,
      redrive: { deadLetterQueue: 'q:failed', maxReceiveCount: 4 } });
    expect(await client.send('q:jobs', 'héllo', { groupId: 'g', deduplicationId: 'd', delaySeconds: 3, eventName: 'job:queued', schemaVersion: 1 })).toEqual({ message_id: 'm' });
    const [message] = await client.receive('q:jobs', { max: 5, waitSeconds: 1, visibilityTimeoutSeconds: 90, consumerGroupId: 'workers' });
    const extended = await client.extend('q:jobs', message.receipt_handle, 90);
    expect(extended).toEqual({ success: true, new_receipt_handle: 'r-next' });
    expect(await client.ack('q:jobs', extended.new_receipt_handle!)).toBe(true);
    expect(seen.every(request => request.auth)).toBe(true);
    expect(seen[0]).toMatchObject({ method: 'PUT', target: '/api/v1/queues/q%3Ajobs', body: { configuration: {
      fifo_queue: true, visibility_timeout_seconds: 60, redrive_policy: { dead_letter_target_arn: 'arn:message-queue:queue:q:failed', max_receive_count: 4 },
    } } });
    expect(seen[1].body).toEqual({ message_body: 'héllo', message_group_id: 'g', message_deduplication_id: 'd', delay_seconds: 3, event_name: 'job:queued', schema_version: 1 });
    expect(seen[2]).toMatchObject({ method: 'POST', target: '/api/v1/queues/q%3Ajobs/messages/receive',
      body: { max_number_of_messages: 5, wait_time_seconds: 1, visibility_timeout: 90, consumer_group_id: 'workers' } });
    expect(seen[4].target).toBe('/api/v1/queues/q%3Ajobs/messages/r-next');
  });

  it('signs subscription lifetime, membership, offsets and bounded history requests', async () => {
    const subscription = { id: 'consumer:search', generation: '12345678-1234-1234-1234-123456789abc', startPosition: 'earliest', cursor: 1, committedOffset: 0 };
    const member = { id: 'worker:one', token: 'abcdef12-1234-1234-1234-123456789abc', expiresAt: Date.now() + 30000 };
    const seen: Array<{ method: string; target: string; body: unknown }> = [];
    const baseUrl = await fixture((req, res, body) => {
      expect(verifyServiceRequest(req.headers['x-service-auth'] as string, { method: req.method!, target: req.url!, body },
        { secret: 'test-secret', allowedServices: ['client'], audience: 'message-queue' }).ok).toBe(true);
      seen.push({ method: req.method!, target: req.url!, body: body ? JSON.parse(body) : undefined });
      const result = req.url!.includes('/subscription-history?') ? { queueGeneration: subscription.generation, cursor: 1, throughSequence: 2, retained: 1, expired: 0, missingEligibilitySequences: [], pending: true }
        : req.url!.endsWith('/join') || req.url!.endsWith('/heartbeat') ? { member }
        : req.url!.endsWith('/receive') ? { messages: [] }
        : req.method === 'PUT' ? { subscription, created: true }
        : req.method === 'GET' ? { subscription } : { success: true };
      res.end(JSON.stringify(result));
    });
    const client = new HttpMessageQueue({ baseUrl, secret: 'test-secret', serviceId: 'client' });
    expect(await client.ensureSubscription('q', subscription.id, 'earliest')).toEqual({ subscription, created: true });
    expect(await client.getSubscription('q', subscription.id)).toEqual(subscription);
    expect(await client.joinSubscription('q', subscription, member.id, 30)).toEqual(member);
    expect(await client.heartbeatSubscription('q', subscription, member, 60)).toEqual(member);
    await client.commitSubscriptionOffset('q', subscription, member, 1);
    await client.receive('q', { subscription });
    await client.leaveSubscription('q', subscription, member);
    await client.removeSubscription('q', subscription);
    await client.inventorySubscriptionHistory('q', { cursor: 0, throughSequence: 2, maxItems: 1, queueGeneration: subscription.generation });
    expect(seen[0]).toEqual({ method: 'PUT', target: '/api/v1/queues/q/subscriptions/consumer%3Asearch', body: { startPosition: 'earliest' } });
    expect(seen[2]).toMatchObject({ method: 'POST', target: '/api/v1/queues/q/subscriptions/consumer%3Asearch/members/worker%3Aone/join', body: { generation: subscription.generation, leaseSeconds: 30 } });
    expect(seen[3].body).toEqual({ generation: subscription.generation, token: member.token, leaseSeconds: 60 });
    expect(seen[4].body).toEqual({ generation: subscription.generation, member, offset: 1 });
    expect(seen[5].body).toMatchObject({ subscription });
    expect(seen[6].body).toEqual({ generation: subscription.generation, token: member.token });
    expect(seen[7]).toMatchObject({ method: 'DELETE', body: { generation: subscription.generation } });
    expect(seen[8].target).toContain('/subscription-history?cursor=0&maxItems=1&queueGeneration=');
  });

  it('only treats a typed subscription absence as missing', async () => {
    let code = 'SubscriptionDoesNotExist';
    const baseUrl = await fixture((_req, res) => { res.writeHead(404); res.end(JSON.stringify({ error_code: code })); });
    const client = new HttpMessageQueue({ baseUrl });
    expect(await client.getSubscription('q', 'group')).toBeNull();
    code = 'QueueDoesNotExist';
    await expect(client.getSubscription('q', 'group')).rejects.toMatchObject({ code });
    code = 'NotFound';
    await expect(client.getSubscription('q', 'group')).rejects.toMatchObject({ code });
  });

  it('rejects configuration conflicts unless an operator explicitly inspects them', async () => {
    const baseUrl = await fixture((_req, res) => { res.writeHead(409); res.end(JSON.stringify({ status: 'conflict', conflicts: [{ field: 'fifo_queue', current: false, requested: true }] })); });
    const client = new HttpMessageQueue({ baseUrl });
    await expect(client.ensureQueue({ name: 'q', fifo: true, visibilityTimeoutSeconds: 60 })).rejects.toMatchObject({ status: 409, code: 'ConfigurationConflict' });
    expect(await client.ensure('q', { fifo_queue: true }, { allowConflict: true })).toMatchObject({ status: 'conflict', conflicts: [{ field: 'fifo_queue' }] });
  });

  it.each([400, 404])('only recognizes explicit stale receipt errors (%s)', async status => {
    let code = 'ValidationException';
    const baseUrl = await fixture((_req, res) => { res.writeHead(status); res.end(JSON.stringify({ error_code: code })); });
    const client = new HttpMessageQueue({ baseUrl });
    await expect(client.ack('q', 'r')).rejects.toMatchObject({ status, code });
    code = 'QueueDoesNotExist';
    await expect(client.extend('q', 'r', 60)).rejects.toMatchObject({ status, code });
    code = 'InvalidReceiptHandle';
    expect(await client.ack('q', 'r')).toBe(false);
    expect(await client.extend('q', 'r', 60)).toEqual({ success: false });
  });

  it.each([[410, 'ReceiptHandleExpired'], [409, 'ReceiptHandleNotActive']] as const)(
    'treats an expired or no longer active receipt (%s %s) as stale, not as a server fault', async (status, code) => {
      const baseUrl = await fixture((_req, res) => { res.writeHead(status); res.end(JSON.stringify({ error_code: code })); });
      const client = new HttpMessageQueue({ baseUrl });
      expect(await client.ack('q', 'r')).toBe(false);
      expect(await client.extend('q', 'r', 60)).toEqual({ success: false });
    });

  it('preserves status and Retry-After for non-JSON failures without leaking bodies', async () => {
    const baseUrl = await fixture((_req, res) => { res.writeHead(503, { 'retry-after': '7' }); res.end('<html>private password</html>'); });
    await expect(new HttpMessageQueue({ baseUrl }).send('q', 'sensitive')).rejects.toMatchObject({
      status: 503, code: 'HttpError', retryAfterMs: 7000, message: 'Queue POST request failed (503, HttpError)',
    });
  });

  it('distinguishes missing metadata from permission or routing failures', async () => {
    let code = 'QueueDoesNotExist';
    const baseUrl = await fixture((_req, res) => { res.writeHead(404); res.end(JSON.stringify({ error_code: code })); });
    const client = new HttpMessageQueue({ baseUrl });
    expect(await client.inspect('q')).toBeNull();
    code = 'NotFound';
    await expect(client.inspect('q')).rejects.toMatchObject({ status: 404, code: 'NotFound' });
  });

  it('uses signed root readiness and unwraps owner attributes without losing fields', async () => {
    const targets: string[] = [];
    const baseUrl = await fixture((req, res, body) => {
      expect(verifyServiceRequest(req.headers['x-service-auth'] as string, { method: req.method!, target: req.url!, body },
        { secret: 'test-secret', allowedServices: ['client'], audience: 'message-queue' }).ok).toBe(true);
      targets.push(req.url!);
      res.end(JSON.stringify(req.url === '/ready' ? { status: 'ready' } : { attributes: { ApproximateNumberOfMessages: '7', MaximumMessageSize: '100' } }));
    });
    const client = new HttpMessageQueue({ baseUrl, secret: 'test-secret', serviceId: 'client' });
    await client.ready();
    expect(await client.attributes('q')).toEqual({ ApproximateNumberOfMessages: '7', MaximumMessageSize: '100' });
    expect(await client.inspect('q')).toMatchObject({ ready: 7 });
    expect(targets[0]).toBe('/ready');
  });

  it('rejects storage-unready and success-shaped invalid readiness', async () => {
    let status = 503;
    const baseUrl = await fixture((_req, res) => { res.writeHead(status); res.end(JSON.stringify({ status: 'not_ready' })); });
    const client = new HttpMessageQueue({ baseUrl });
    await expect(client.ready()).rejects.toMatchObject({ status: 503 });
    status = 200;
    await expect(client.ready()).rejects.toMatchObject({ code: 'InvalidResponse' });
  });

  it.each(['ready', 'attributes'] as const)('bounds a stalled %s response body', async operation => {
    const baseUrl = await fixture((_req, res) => { res.writeHead(200); res.write('{'); });
    const client = new HttpMessageQueue({ baseUrl, timeoutMs: 30 });
    await expect(operation === 'ready' ? client.ready() : client.attributes('q')).rejects.toMatchObject({ code: 'Timeout' });
  });

  it('uses a single deadline through stalled response bodies', async () => {
    const baseUrl = await fixture((_req, res) => { res.writeHead(200); res.write('{'); });
    await expect(new HttpMessageQueue({ baseUrl, timeoutMs: 40 }).send('q', 'x')).rejects.toMatchObject({ code: 'Timeout' });
  });

  it('does not follow redirects with signed or caller-provided headers', async () => {
    const baseUrl = await fixture((_req, res) => { res.writeHead(302, { location: '/elsewhere' }); res.end(); });
    await expect(new HttpMessageQueue({ baseUrl }).send('q', 'x')).rejects.toMatchObject({ code: 'TransportError' });
  });
});

describe('bounded client operations and validation', () => {
  it.each(['http://user:pass@localhost', 'http://localhost/api/v1', 'http://localhost/?q=1', 'ftp://localhost', 'http://localhost/#fragment'])('rejects non-origin baseUrl %s', baseUrl => {
    expect(() => new HttpMessageQueue({ baseUrl })).toThrow();
  });

  it('bounds a stalled signing hook before any fetch', async () => {
    const fetchImpl = jest.fn<typeof fetch>();
    const client = new HttpMessageQueue({ baseUrl: 'http://localhost', timeoutMs: 20, fetchImpl,
      requestHeaders: () => new Promise(() => {}) });
    await expect(client.send('q', 'x')).rejects.toMatchObject({ code: 'Timeout' });
    expect(fetchImpl).not.toHaveBeenCalled();
  });

  it('cancels even when a custom fetch ignores AbortSignal', async () => {
    const controller = new AbortController();
    const fetchImpl = jest.fn<typeof fetch>(() => new Promise(() => {}));
    const client = new HttpMessageQueue({ baseUrl: 'http://localhost', fetchImpl });
    const pending = client.receive('q', { signal: controller.signal });
    controller.abort();
    await expect(pending).rejects.toMatchObject({ code: 'Aborted' });
  });

  it('does not send a mutation if it was already cancelled', async () => {
    const fetchImpl = jest.fn<typeof fetch>();
    const client = new HttpMessageQueue({ baseUrl: 'http://localhost', fetchImpl });
    await expect(client.send('q', 'x', { signal: AbortSignal.abort() })).rejects.toMatchObject({ code: 'Aborted' });
    expect(fetchImpl).not.toHaveBeenCalled();
  });

  it('adds long-poll wait to its default deadline', async () => {
    const fetchImpl = jest.fn<typeof fetch>(() => new Promise(resolve => setTimeout(() => resolve(Response.json({ messages: [] })), 40)));
    const client = new HttpMessageQueue({ baseUrl: 'http://localhost', timeoutMs: 10, fetchImpl });
    expect(await client.receive('q', { waitSeconds: 1 })).toEqual([]);
  });

  it.each(['not-json', '{}', '{"messages":[{"body":"x"}]}'])('rejects invalid successful responses %s', body => {
    const client = new HttpMessageQueue({ baseUrl: 'http://localhost', fetchImpl: async () => new Response(body) });
    return expect(client.receive('q')).rejects.toMatchObject({ code: 'InvalidResponse' });
  });

  it('rejects malformed subscription, membership and inventory responses', async () => {
    const subscription = { id: 'group', generation: '12345678-1234-1234-1234-123456789abc', startPosition: 'earliest', cursor: 1, committedOffset: 0 };
    const member = { id: 'worker', token: subscription.generation, expiresAt: Date.now() + 30000 };
    let response: unknown;
    const client = new HttpMessageQueue({ baseUrl: 'http://localhost', fetchImpl: async () => Response.json(response) });
    for (const invalid of [null, { ...subscription, id: '' }, { ...subscription, generation: '-'.repeat(36) }, { ...subscription, cursor: 0.5 }, { ...subscription, committedOffset: 2 }]) {
      response = { subscription: invalid, created: true };
      await expect(client.ensureSubscription('q', 'group', 'earliest')).rejects.toMatchObject({ code: 'InvalidResponse' });
    }
    for (const invalid of [null, { ...member, token: '' }, { ...member, expiresAt: Infinity }]) {
      response = { member: invalid };
      await expect(client.joinSubscription('q', subscription, 'worker')).rejects.toMatchObject({ code: 'InvalidResponse' });
    }
    const page = { queueGeneration: subscription.generation, cursor: 1, throughSequence: 2, pending: true, retained: 1, expired: 0, missingEligibilitySequences: [] };
    for (const invalid of [{ ...page, pending: false }, { ...page, cursor: 3 }, { ...page, missingEligibilitySequences: [2] }, { ...page, queueGeneration: '' }]) {
      response = invalid;
      await expect(client.inventorySubscriptionHistory('q')).rejects.toMatchObject({ code: 'InvalidResponse' });
    }
    response = { success: false };
    await expect(client.removeSubscription('q', subscription)).rejects.toMatchObject({ code: 'InvalidResponse' });
    await expect(client.commitSubscriptionOffset('q', subscription, member, 1)).rejects.toMatchObject({ code: 'InvalidResponse' });
  });

  it('does not report success for an empty or false acknowledgement', async () => {
    let response = {};
    const client = new HttpMessageQueue({ baseUrl: 'http://localhost', fetchImpl: async () => Response.json(response) });
    await expect(client.ack('q', 'r')).rejects.toBeInstanceOf(MessageQueueError);
    response = { success: false };
    expect(await client.ack('q', 'r')).toBe(false);
  });
});

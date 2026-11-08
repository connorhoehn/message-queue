import { afterEach, expect, it } from '@jest/globals';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { HttpMessageQueue } from '../../dist/client/index.cjs';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';

const before = { ...process.env };
let server: Server | undefined;
let queues: QueueService | undefined;
afterEach(async () => {
  process.env = { ...before };
  if (server) {
    server.closeAllConnections();
    await new Promise<void>(resolve => server!.close(() => resolve()));
  }
  await queues?.shutdownAll();
});

it('uses the public client against the signed broker routes without a wire adapter', async () => {
  process.env.MQ_SERVICE_AUTH_SECRET = 'local-contract-test';
  process.env.MQ_SERVICE_AUTH_ALLOWED_SERVICES = 'contract-client';
  process.env.SCHEMA_VALIDATION_ENABLED = 'false';
  queues = new QueueService();
  server = createServer(createApp(queues, { insecure: true }));
  await new Promise<void>(resolve => server!.listen(0, '127.0.0.1', resolve));
  const client = new HttpMessageQueue({ baseUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    secret: 'local-contract-test', serviceId: 'contract-client' });
  await client.ready();
  await client.ensureQueue({ name: 'client-contract', fifo: true, visibilityTimeoutSeconds: 30 });
  await client.ensureQueue({ name: 'client-contract', fifo: true, visibilityTimeoutSeconds: 30 });
  await expect(client.ensureQueue({ name: 'client-contract', fifo: false, visibilityTimeoutSeconds: 30 })).rejects.toMatchObject({ status: 409 });
  const sent = await client.send('client-contract', 'contract body', { groupId: 'job-1', deduplicationId: 'event-1' });
  const [received] = await client.receive('client-contract', { max: 1, visibilityTimeoutSeconds: 60 });
  expect(received).toMatchObject({ message_id: sent.message_id, body: 'contract body', approximate_receive_count: 1, message_group_id: 'job-1' });
  const extended = await client.extend('client-contract', received.receipt_handle, 90);
  expect(extended.success).toBe(true);
  expect(await client.ack('client-contract', extended.new_receipt_handle ?? received.receipt_handle)).toBe(true);
  expect(await client.receive('client-contract')).toEqual([]);
  expect(await client.inspect('client-contract')).toMatchObject({ ready: 0, inFlight: 0, fifo: true });
  expect(await client.attributes('client-contract')).toMatchObject({ FifoQueue: 'true' });
  expect(await client.inspect('absent-contract')).toBeNull();
});

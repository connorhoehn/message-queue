// test/integration/ws-redis-fanout.test.ts
//
// Phase 5.5 / hub#1015 — cross-pod WebSocket fan-out smoke test.
//
// Premise being smoke-tested:
//   - Two MQ pods share a backing store (managed-nosql-store/DDB).
//   - Both pods point at the same Redis (`REDIS_URL`).
//   - A WebSocket subscriber connected to pod A receives messages
//     produced by an HTTP `SendMessage` landing on pod B.
//
// The fan-out path under test:
//   1. pod B writes the message to the shared store.
//   2. pod B's local QueueInstance emits 'message-available'.
//   3. WebSocketService on pod B publishes `mq:ws:queue:<q>` to Redis.
//   4. pod A's adapter (subscribed because a local WS client called
//      `subscribe { queueName }` first) receives the event and wakes
//      its local pollQueue.
//   5. pod A receives the message from the shared store and pushes
//      it down to its WS client.
//
// Env-var contract (ALL must be set to actually run; otherwise the
// suite skips with a console warning and 0 failed assertions):
//
//   MQ_FANOUT_SMOKE=true            <- master gate; default-unset = skip
//   MQ_FANOUT_NODE_A_URL=http://localhost:3000     <- WS subscriber pod
//   MQ_FANOUT_NODE_B_URL=http://localhost:3100     <- HTTP sender pod
//
// See `docker-compose.smoke.yml` (--profile fanout) for the operator
// workflow that brings the necessary services up locally.

import http from 'http';
import { WebSocket } from 'ws';

const SMOKE_ENABLED = process.env.MQ_FANOUT_SMOKE === 'true';
const NODE_A = process.env.MQ_FANOUT_NODE_A_URL ?? 'http://localhost:3000';
const NODE_B = process.env.MQ_FANOUT_NODE_B_URL ?? 'http://localhost:3100';
const QUEUE = `mq-fanout-smoke-${Date.now()}`;
const TIMEOUT_MS = 15_000;

const describeOrSkip = SMOKE_ENABLED ? describe : describe.skip;

if (!SMOKE_ENABLED) {
  // eslint-disable-next-line no-console -- intentional one-liner for operators
  console.warn(
    '[ws-redis-fanout] MQ_FANOUT_SMOKE!=true — skipping fan-out smoke suite. ' +
      'Boot `docker compose -f docker-compose.smoke.yml --profile fanout up -d --build` and re-run.',
  );
}

describeOrSkip('WebSocket cross-pod fan-out smoke (P5.5 / hub#1015)', () => {
  beforeAll(async () => {
    // Create the queue on pod A. Either pod would work (shared store),
    // but funneling create-side state through one URL makes the test
    // shape easier to reason about.
    await httpJson(NODE_A, 'POST', '/api/v1/queues', { queue_name: QUEUE });
  }, TIMEOUT_MS);

  afterAll(async () => {
    // Best-effort cleanup — don't fail the suite if the queue is
    // already gone (e.g. test ran against a fresh DDB table).
    try {
      await httpJson(NODE_A, 'DELETE', `/api/v1/queues/${QUEUE}`, undefined);
    } catch (_err) {
      // ignore
    }
  }, TIMEOUT_MS);

  it(
    'pod-A WS subscriber receives a message produced by pod-B HTTP send',
    async () => {
      const wsUrl = NODE_A.replace(/^http/, 'ws') + '/ws';
      const ws = new WebSocket(wsUrl);

      const messagePromise = new Promise<any>((resolve, reject) => {
        const t = setTimeout(
          () => reject(new Error(`Timed out waiting for fan-out message after ${TIMEOUT_MS}ms`)),
          TIMEOUT_MS,
        );
        ws.on('message', (raw) => {
          const payload = JSON.parse(raw.toString());
          if (payload.type === 'message' && payload.queueName === QUEUE) {
            clearTimeout(t);
            resolve(payload);
          }
        });
        ws.on('error', (err) => {
          clearTimeout(t);
          reject(err);
        });
      });

      // Subscribe to the queue on pod A; await the 'subscribed' ack.
      await new Promise<void>((resolve, reject) => {
        ws.once('open', () => {
          const onAck = (raw: any) => {
            const p = JSON.parse(raw.toString());
            if (p.type === 'subscribed' && p.queueName === QUEUE) {
              ws.off('message', onAck);
              resolve();
            }
          };
          ws.on('message', onAck);
          ws.send(
            JSON.stringify({ type: 'subscribe', queueName: QUEUE, acknowledgmentEnabled: false }),
          );
        });
        ws.once('error', reject);
      });

      // Give pod-B's subscriber-side handler a brief window to land
      // its SUBSCRIBE on Redis before we send. Without this race
      // guard a too-fast send can land before pod-A is listening.
      await new Promise((r) => setTimeout(r, 250));

      // Send on pod B. Body is a small JSON envelope — bytes-only;
      // the queue layer does not interpret it.
      await httpJson(NODE_B, 'POST', `/api/v1/queues/${QUEUE}/messages`, {
        message_body: 'hello from pod-B',
      });

      const received = await messagePromise;
      expect(received.queueName).toBe(QUEUE);
      expect(received.message.body).toBe('hello from pod-B');

      ws.close();
    },
    TIMEOUT_MS,
  );
});

// ---------------------------------------------------------------------------
// Minimal HTTP helper. Kept local so the integration suite has no
// dependency on supertest's Express coupling — these calls cross
// process boundaries to real running pods.
// ---------------------------------------------------------------------------
function httpJson(
  baseUrl: string,
  method: 'GET' | 'POST' | 'DELETE',
  path: string,
  body: unknown,
): Promise<any> {
  return new Promise((resolve, reject) => {
    const url = new URL(path, baseUrl);
    const payload = body === undefined ? '' : JSON.stringify(body);
    const req = http.request(
      {
        hostname: url.hostname,
        port: url.port,
        path: url.pathname + url.search,
        method,
        headers: {
          'content-type': 'application/json',
          'content-length': Buffer.byteLength(payload).toString(),
        },
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on('data', (c: Buffer) => chunks.push(c));
        res.on('end', () => {
          const text = Buffer.concat(chunks).toString('utf-8');
          if (res.statusCode! >= 200 && res.statusCode! < 300) {
            resolve(text ? JSON.parse(text) : {});
          } else {
            reject(new Error(`HTTP ${res.statusCode} ${method} ${url.toString()}: ${text}`));
          }
        });
      },
    );
    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
}

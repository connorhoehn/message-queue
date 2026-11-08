// Contract test: /health + /ready probe shapes.
//
// Locks the response shape that event-catalog's DurableTransport
// (and any other consumer) probes. If a future refactor changes
// the shape or status semantics, this test fails — keeping
// MESSAGE_QUEUE_URL consumers stable across releases. See
// docs/event-catalog-binding.md for the consumer-facing contract.
//
// Post-Raft cleanup: message-queue is now single-node-only. The
// `clusterManager` arg to `createApp` and the cluster-mode probe
// branches were deleted (dead production code — never constructed).
// This contract test now only covers the single-node shape, which is
// the only shape consumers ever observe.

import request from 'supertest';
import type { Application } from 'express';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';

describe('/health + /ready probe contract', () => {
  const originalEnv = { ...process.env };

  afterEach(() => {
    process.env = { ...originalEnv };
  });

  describe('single-node mode', () => {
    let app: Application;

    beforeEach(() => {
      app = createApp(new QueueService(), { insecure: true });
    });

    test('GET /health returns 200 with {status: "healthy"} and no cluster field', async () => {
      const res = await request(app).get('/health').expect(200);
      expect(res.body).toEqual({ status: 'healthy', insecureDevMode: true });
      expect(res.body.cluster).toBeUndefined();
    });

    test('GET /ready returns 200 with {status: "ready"}', async () => {
      const res = await request(app).get('/ready').expect(200);
      expect(res.body).toEqual({ status: 'ready' });
    });
  });
});

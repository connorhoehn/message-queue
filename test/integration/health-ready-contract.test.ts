// Contract test: /health + /ready probe shapes.
//
// Locks the response shape that event-catalog's DurableTransport
// (and any other consumer) probes. If a future refactor changes
// the shape or status semantics, this test fails — keeping
// MESSAGE_QUEUE_URL consumers stable across releases. See
// docs/event-catalog-binding.md for the consumer-facing contract.

import request from 'supertest';
import type { Application } from 'express';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';

type StubMember = { id: string };

interface StubClusterFacade {
  getCluster(): { clusterManager: { getAliveMembers(): StubMember[] } } | null;
}

function stubClusterManager(
  cluster: { members: StubMember[] } | null,
): StubClusterFacade {
  const clusterObj =
    cluster === null
      ? null
      : {
          clusterManager: {
            getAliveMembers: (): StubMember[] => cluster.members,
          },
        };
  return {
    getCluster: () => clusterObj,
  } as unknown as ClusterManager;
}

describe('/health + /ready probe contract', () => {
  const originalEnv = { ...process.env };

  afterEach(() => {
    process.env = { ...originalEnv };
  });

  describe('single-node mode (no ClusterManager)', () => {
    let app: Application;

    beforeEach(() => {
      delete process.env.CLUSTER_ENABLED;
      app = createApp(new QueueService());
    });

    test('GET /health returns 200 with {status: "healthy"} and no cluster field', async () => {
      const res = await request(app).get('/health').expect(200);
      expect(res.body).toEqual({ status: 'healthy' });
      expect(res.body.cluster).toBeUndefined();
    });

    test('GET /ready returns 200 with {status: "ready"}', async () => {
      const res = await request(app).get('/ready').expect(200);
      expect(res.body).toEqual({ status: 'ready' });
    });
  });

  describe('cluster mode — happy path with quorum', () => {
    let app: Application;

    beforeEach(() => {
      process.env.CLUSTER_ENABLED = 'true';
      process.env.NODE_ID = 'node-A';
      process.env.SEED_NODES = 'node-A:9090,node-B:9090,node-C:9090';
      process.env.REPLICATION_FACTOR = '3';
      const cm = stubClusterManager({
        members: [{ id: 'node-A' }, { id: 'node-B' }, { id: 'node-C' }],
      });
      app = createApp(new QueueService(), cm);
    });

    test('GET /health returns 200 with documented cluster sub-shape', async () => {
      const res = await request(app).get('/health').expect(200);
      expect(res.body.status).toBe('healthy');
      expect(res.body.cluster).toEqual({
        node_id: 'node-A',
        peer_count: 3,
        leader_id: null,
        is_leader: false,
        members: ['node-A', 'node-B', 'node-C'],
        has_quorum: true,
      });
    });

    test('GET /ready returns 200 with cluster summary', async () => {
      const res = await request(app).get('/ready').expect(200);
      expect(res.body.status).toBe('ready');
      expect(res.body.cluster).toEqual({
        node_id: 'node-A',
        peer_count: 3,
      });
    });
  });

  describe('cluster mode — degraded (lost quorum)', () => {
    test('GET /health returns 200 with status:"degraded" + has_quorum:false', async () => {
      process.env.CLUSTER_ENABLED = 'true';
      process.env.NODE_ID = 'node-A';
      process.env.SEED_NODES = 'node-A:9090,node-B:9090,node-C:9090';
      process.env.REPLICATION_FACTOR = '3';
      const cm = stubClusterManager({ members: [{ id: 'node-A' }] });
      const app = createApp(new QueueService(), cm);

      const res = await request(app).get('/health').expect(200);
      expect(res.body.status).toBe('degraded');
      expect(res.body.cluster?.has_quorum).toBe(false);
      expect(res.body.cluster?.peer_count).toBe(1);
    });
  });

  describe('cluster mode — failure modes', () => {
    beforeEach(() => {
      process.env.CLUSTER_ENABLED = 'true';
      process.env.NODE_ID = 'node-A';
      process.env.SEED_NODES = 'node-A:9090,node-B:9090,node-C:9090';
      process.env.REPLICATION_FACTOR = '3';
    });

    test('GET /health returns 503 with status:"unhealthy" when cluster not initialized', async () => {
      const cm = stubClusterManager(null);
      const app = createApp(new QueueService(), cm);

      const res = await request(app).get('/health').expect(503);
      expect(res.body).toEqual({ status: 'unhealthy' });
    });

    test('GET /ready returns 503 with reason:"cluster not initialized"', async () => {
      const cm = stubClusterManager(null);
      const app = createApp(new QueueService(), cm);

      const res = await request(app).get('/ready').expect(503);
      expect(res.body.status).toBe('not_ready');
      expect(res.body.reason).toBe('cluster not initialized');
    });

    test('GET /ready returns 503 with reason:"no peers discovered" when member list empty', async () => {
      const cm = stubClusterManager({ members: [] });
      const app = createApp(new QueueService(), cm);

      const res = await request(app).get('/ready').expect(503);
      expect(res.body.status).toBe('not_ready');
      expect(res.body.reason).toBe('no peers discovered');
    });
  });
});

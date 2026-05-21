// Express application setup

import express from 'express';
import cors from 'cors';
import { pinoHttp } from 'pino-http';
import swaggerUi from 'swagger-ui-express';
import logger from '../logger.js';
import { loadConfig } from '../config.js';
import { QueueService } from '../services/QueueService.js';
import { createQueueRoutes } from '../api/routes.js';
import { errorHandler } from '../api/errorHandler.js';
import { metricsCollector } from '../api/metrics.js';
import { QuotaEnforcer } from '../api/quotaMiddleware.js';
import { AuthManager } from '../api/authMiddleware.js';
import { swaggerSpec } from '../api/swagger.js';
import { requestIdMiddleware } from './middleware/requestId.js';
import type { ClusterManager } from '../services/ClusterManager.js';
import { SchemaCatalogClient } from '../services/SchemaCatalogClient.js';
import { SchemaValidator } from '../services/SchemaValidator.js';

export function createApp(queueService: QueueService, clusterManager?: ClusterManager | null) {
  const app = express();
  const config = loadConfig();

  // Request ID middleware (must come first for tracing)
  app.use(requestIdMiddleware);

  // Initialize quota enforcer
  const quotaEnforcer = new QuotaEnforcer({
    enabled: config.quotaEnabled,
    defaultLimits: {
      produceMsgsPerSec: config.defaultSendRateLimit,
      consumeMsgsPerSec: config.defaultReceiveRateLimit,
    },
  });

  // Initialize auth manager
  const authManager = new AuthManager({
    enabled: config.authEnabled,
  });

  // Expose quota enforcer and auth manager for admin routes
  app.locals.quotaEnforcer = quotaEnforcer;
  app.locals.authManager = authManager;

  // Middleware
  app.use(
    pinoHttp({
      logger,
      autoLogging: true,
      customProps: (req) => ({
        requestId: req.requestId,
      }),
      serializers: {
        req: (req) => ({
          method: req.method,
          url: req.url,
          requestId: req.requestId,
        }),
        res: (res: { statusCode: number }) => ({
          statusCode: res.statusCode,
        }),
      },
    })
  );

  app.use(
    cors({
      origin: config.corsOrigins,
      credentials: true,
    })
  );

  app.use(express.json({ limit: `${config.maxMessageSize}b` }));

  // Serve admin UI static files (production builds only)
  app.use('/admin', express.static('dist/admin'));

  // Health check
  app.get('/health', (_req, res) => {
    // Base health: always healthy if process is running
    const health: {
      status: 'healthy' | 'degraded' | 'unhealthy';
      cluster?: {
        node_id: string;
        peer_count: number;
        leader_id: string | null;
        is_leader: boolean;
        members: string[];
        has_quorum: boolean;
      };
    } = { status: 'healthy' };

    // If clustering disabled, return simple healthy
    if (!clusterManager) {
      res.json(health);
      return;
    }

    // Cluster-aware health: report cluster status
    const cluster = clusterManager.getCluster();
    if (!cluster) {
      health.status = 'unhealthy';
      res.status(503).json(health);
      return;
    }

    const aliveMembers = cluster.clusterManager.getAliveMembers();

    // Wave 3: Raft removed. There is no leader/follower distinction in
    // the in-memory registry; durability is delegated to DDB. Cluster
    // health reduces to "peer membership reachable and replicationFactor
    // satisfied."
    const replicationFactor = config.cluster?.replicationFactor ?? 1;
    const hasQuorum = aliveMembers.length >= Math.floor(replicationFactor / 2) + 1;

    health.cluster = {
      node_id: config.cluster?.nodeId || 'unknown',
      peer_count: aliveMembers.length,
      leader_id: null,
      is_leader: false,
      members: aliveMembers.map(m => m.id),
      has_quorum: hasQuorum,
    };

    if (!hasQuorum) {
      health.status = 'degraded';
    }

    res.json(health);
  });

  // Readiness check
  app.get('/ready', (_req, res) => {
    // If clustering is disabled, always ready
    if (!clusterManager) {
      res.json({ status: 'ready' });
      return;
    }

    // Cluster-aware readiness: cluster joined + peers discovered.
    // Wave 3: no Raft leader to wait for — the in-memory registry is
    // ready as soon as the cluster facade is started.
    const cluster = clusterManager.getCluster();
    if (!cluster) {
      res.status(503).json({
        status: 'not_ready',
        reason: 'cluster not initialized'
      });
      return;
    }

    // Check ClusterManager reports healthy members
    const aliveMembers = cluster.clusterManager.getAliveMembers();
    if (aliveMembers.length === 0) {
      res.status(503).json({
        status: 'not_ready',
        reason: 'no peers discovered',
      });
      return;
    }

    // All checks pass
    res.json({
      status: 'ready',
      cluster: {
        node_id: config.cluster?.nodeId,
        peer_count: aliveMembers.length,
      },
    });
  });

  // Metrics endpoint
  app.get('/metrics', (_req, res) => {
    res.set('Content-Type', 'text/plain; version=0.0.4');
    res.send(metricsCollector.toPrometheus());
  });

  // Swagger documentation
  app.use('/docs', swaggerUi.serve, swaggerUi.setup(swaggerSpec));

  // OpenAPI spec JSON endpoint
  app.get('/openapi.json', (_req, res) => {
    res.json(swaggerSpec);
  });

  // Phase 5 (wave3-mq-7): wire schema validation. Enabled by default; set
  // SCHEMA_VALIDATION_ENABLED=false to disable (e.g. in testing environments).
  // When disabled, the schemaValidation option is omitted and the publish
  // path behaves identically to pre-Phase-5. When enabled, the publish
  // handler will look up the event in event-catalog and apply the
  // per-event validationMode.
  let routesOptions: Parameters<typeof createQueueRoutes>[3] = {};
  if (config.schemaValidationEnabled) {
    routesOptions = {
      schemaValidation: {
        queueService,
        catalogClient: new SchemaCatalogClient({ baseUrl: config.eventCatalogUrl }),
        validator: new SchemaValidator(),
      },
    };
    logger.info(
      { eventCatalogUrl: config.eventCatalogUrl },
      'Schema validation enabled (event-catalog-backed)',
    );
  }

  // API routes
  app.use('/api/v1', createQueueRoutes(queueService, quotaEnforcer, authManager, routesOptions));

  // Error handler
  app.use(errorHandler);

  return app;
}

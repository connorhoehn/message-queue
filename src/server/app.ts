// Express application setup

import express from 'express';
import { withTimeout } from 'distributed-core';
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
import { ServiceAuth } from '../api/serviceAuth.js';
import { swaggerSpec } from '../api/swagger.js';
import { requestIdMiddleware } from './middleware/requestId.js';
import { SchemaCatalogClient } from '../services/SchemaCatalogClient.js';
import { SchemaValidator } from '../services/SchemaValidator.js';
import { buildReplicationServices } from '../services/CrossDCReplication.js';
import { setDefaultMetricsPort } from '../services/MetricsPort.js';

export interface AppLifecycle {
  /** Production boot supplies a bounded probe for required durable storage. */
  checkReady?: () => Promise<void>;
  isDraining?: () => boolean;
  /** Host's single INSECURE_DEV_MODE read; false (the default) keeps every security default closed. */
  insecure?: boolean;
}

export function createApp(queueService: QueueService, lifecycle: AppLifecycle = {}, serviceAuth = new ServiceAuth({ insecure: lifecycle.insecure })) {
  const app = express();
  const config = loadConfig({ insecure: lifecycle.insecure });

  // Wire the services-layer metrics port to the api-layer collector so
  // any services constructed without an explicit `metrics` port (which
  // is the common case for production boot AND integration tests that
  // bootstrap QueueService directly) bump real counters readable at
  // `/metrics`. Without this, the default port is Noop and integration
  // tests asserting on Prometheus output see zero bumps. Idempotent —
  // production `server/index.ts` also calls this, the later call wins
  // and both supply the same `metricsCollector` singleton. See hub#1254
  // / hub#1317.
  setDefaultMetricsPort(metricsCollector);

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
    adminToken: config.adminToken,
  });

  // Expose quota enforcer and auth manager for admin routes
  app.locals.quotaEnforcer = quotaEnforcer;
  app.locals.authManager = authManager;

  // hub#1011 — pre-build cross-DC replication services from config.
  // Pairs are initialized but NOT started; operators drive lifecycle
  // via /admin/replication/start. The map is empty when
  // REPLICATION_PAIRS is unset.
  const replicationServices = buildReplicationServices(config.replicationPairs);
  app.locals.replicationServices = replicationServices;
  if (replicationServices.size > 0) {
    logger.info(
      { count: replicationServices.size, pairs: [...replicationServices.keys()] },
      'Cross-DC replication pairs initialized (use /admin/replication/start to begin)',
    );
  }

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

  app.use(express.json({ limit: `${config.maxMessageSize}b`, verify: serviceAuth.captureBody }));

  // Health check — single-node-only after Raft removal. Always healthy
  // if the process is up; cluster-aware probes were dead code (the
  // facade was never constructed in production) so they were deleted
  // along with parseClusterConfig in the post-Raft cleanup.
  app.get('/health', (_req, res) => {
    // Only reported when on, so the production probe body stays exactly {status}.
    res.json(lifecycle.insecure ? { status: 'healthy', insecureDevMode: true } : { status: 'healthy' });
  });

  // Dependency outages remove readiness without turning liveness into a
  // restart loop. Hydration completes before production opens the listener.
  app.get('/ready', async (_req, res) => {
    if (serviceAuth.unavailable) {
      res.status(503).json({ status: 'not_ready', reason: 'service_auth_not_configured' });
      return;
    }
    if (lifecycle.isDraining?.()) {
      res.status(503).json({ status: 'not_ready', reason: 'draining' });
      return;
    }
    try {
      if (lifecycle.checkReady) await withTimeout(lifecycle.checkReady(), 2000);
      if (lifecycle.isDraining?.()) {
        res.status(503).json({ status: 'not_ready', reason: 'draining' });
        return;
      }
      res.json({ status: 'ready' });
    } catch {
      res.status(503).json({ status: 'not_ready', reason: 'storage_unavailable' });
    }
  });

  // Only queue-free health probes are public. Protect ACL administration,
  // receipts and metrics with the same boundary as publish/receive.
  app.use(serviceAuth.middleware);
  app.use('/admin', express.static('dist/admin'));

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
  let routesOptions: Parameters<typeof createQueueRoutes>[3] = {
    replicationServices,
  };
  if (config.schemaValidationEnabled) {
    routesOptions = {
      ...routesOptions,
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
  app.use('/api/v1', (_req, res, next) => {
    if (lifecycle.isDraining?.()) {
      res.status(503).json({ error: 'service is draining' });
      return;
    }
    next();
  });
  app.use('/api/v1', createQueueRoutes(queueService, quotaEnforcer, authManager, routesOptions));

  // Error handler
  app.use(errorHandler);

  return app;
}

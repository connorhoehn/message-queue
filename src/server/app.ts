// Express application setup

import express from 'express';
import cors from 'cors';
import pinoHttp from 'pino-http';
import swaggerUi from 'swagger-ui-express';
import logger from '../logger.js';
import { loadConfig } from '../config.js';
import { QueueService } from '../services/QueueService.js';
import { createQueueRoutes } from '../api/routes.js';
import { errorHandler } from '../api/errorHandler.js';
import { metricsCollector } from '../api/metrics.js';
import { QuotaEnforcer } from '../api/quotaMiddleware.js';
import { EndpointRateLimiter } from '../api/endpointRateLimiter.js';
import { AuthManager } from '../api/authMiddleware.js';
import { swaggerSpec } from '../api/swagger.js';
import { requestIdMiddleware } from './middleware/requestId.js';
import { latencyMetricsMiddleware } from './middleware/latencyMetrics.js';

export function createApp(queueService: QueueService) {
  const app = express();
  const config = loadConfig();

  // Request ID middleware (must come first for tracing)
  app.use(requestIdMiddleware);

  // Latency metrics middleware (after request ID, before logging)
  app.use(latencyMetricsMiddleware);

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

  // Initialize endpoint rate limiter
  const endpointRateLimiter = new EndpointRateLimiter({
    sendRateLimit: config.globalSendRateLimit,
    receiveRateLimit: config.globalReceiveRateLimit,
    adminRateLimit: config.globalAdminRateLimit,
  });

  // Expose quota enforcer, auth manager, and rate limiter for routes
  app.locals.quotaEnforcer = quotaEnforcer;
  app.locals.authManager = authManager;
  app.locals.endpointRateLimiter = endpointRateLimiter;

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
        res: (res) => ({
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
    res.json({ status: 'healthy' });
  });

  // Readiness check
  app.get('/ready', (_req, res) => {
    res.json({ status: 'ready' });
  });

  // Metrics endpoint
  app.get('/metrics', (_req, res) => {
    // Collect queue depth snapshot
    const queueDepthSnapshot = new Map<string, { pending: number; inflight: number }>();
    for (const queueName of queueService.listQueues()) {
      const queue = queueService.getQueue(queueName);
      if (queue) {
        const batchedQueue = (queue as any).batchedQueue;
        if (batchedQueue) {
          const pending = batchedQueue.pendingCount?.() ?? 0;
          const inflight = batchedQueue.inflightCount?.() ?? 0;
          queueDepthSnapshot.set(queueName, { pending, inflight });
        }
      }
    }

    res.set('Content-Type', 'text/plain; version=0.0.4');
    res.send(metricsCollector.toPrometheus(queueDepthSnapshot));
  });

  // Swagger documentation
  app.use('/docs', swaggerUi.serve, swaggerUi.setup(swaggerSpec));

  // OpenAPI spec JSON endpoint
  app.get('/openapi.json', (_req, res) => {
    res.json(swaggerSpec);
  });

  // API routes
  app.use('/api/v1', createQueueRoutes(queueService, quotaEnforcer, authManager, endpointRateLimiter));

  // Error handler
  app.use(errorHandler);

  return app;
}

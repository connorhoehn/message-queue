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
import { swaggerSpec } from '../api/swagger.js';

export function createApp(queueService: QueueService) {
  const app = express();
  const config = loadConfig();

  // Middleware
  app.use(
    pinoHttp({
      logger,
      autoLogging: true,
      serializers: {
        req: (req) => ({
          method: req.method,
          url: req.url,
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
    res.set('Content-Type', 'text/plain; version=0.0.4');
    res.send(metricsCollector.toPrometheus());
  });

  // Swagger documentation
  app.use('/docs', swaggerUi.serve, swaggerUi.setup(swaggerSpec));

  // OpenAPI spec JSON endpoint
  app.get('/openapi.json', (_req, res) => {
    res.json(swaggerSpec);
  });

  // API routes
  app.use('/api/v1', createQueueRoutes(queueService));

  // Error handler
  app.use(errorHandler);

  return app;
}

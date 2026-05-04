// Middleware to track API request latency

import type { Request, Response, NextFunction } from 'express';
import { metricsCollector } from '../../api/metrics.js';

export function latencyMetricsMiddleware(req: Request, res: Response, next: NextFunction): void {
  const startTime = Date.now();

  // Record duration when response finishes
  res.on('finish', () => {
    const durationMs = Date.now() - startTime;
    const durationSeconds = durationMs / 1000;

    // Normalize endpoint path (remove IDs, etc)
    const endpoint = normalizeEndpoint(req.path);

    metricsCollector.observeApiDuration(req.method, endpoint, durationSeconds);
  });

  next();
}

function normalizeEndpoint(path: string): string {
  // Replace queue names, message IDs, and other dynamic segments with placeholders
  return path
    .replace(/\/queues\/[^/]+/, '/queues/:name')
    .replace(/\/messages\/[^/]+/, '/messages/:id')
    .replace(/\/groups\/[^/]+/, '/groups/:id')
    .replace(/\/consumers\/[^/]+/, '/consumers/:id');
}

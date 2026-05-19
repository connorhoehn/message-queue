// OpenTelemetry tracing initialization — delegates to distributed-core's
// shared `startTracing` helper (v0.22+). Local NodeSDK boot retired.
//
// DC's helper preserves both behaviors the local impl cared about:
//   - fs/dns auto-instrumentations disabled by default
//   - serviceVersion resolved from process.env.npm_package_version
//
// Env contract (unchanged): OTEL_EXPORTER_OTLP_ENDPOINT, OTEL_SERVICE_NAME.

import { startTracing, type TracingBootstrap } from 'distributed-core';
import logger from './logger.js';

let bootstrap: TracingBootstrap | null = null;

export function initTracing(serviceName: string = 'message-queue') {
  bootstrap = startTracing({ serviceName, logger });
}

export async function shutdownTracing() {
  if (bootstrap) await bootstrap.shutdown();
}

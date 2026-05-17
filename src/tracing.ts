// OpenTelemetry tracing initialization

import { NodeSDK } from '@opentelemetry/sdk-node';
import { getNodeAutoInstrumentations } from '@opentelemetry/auto-instrumentations-node';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { resourceFromAttributes } from '@opentelemetry/resources';
import { SemanticResourceAttributes } from '@opentelemetry/semantic-conventions';
import logger from './logger.js';

let sdk: NodeSDK | null = null;

export function initTracing(serviceName: string = 'message-queue') {
  const endpoint = process.env.OTEL_EXPORTER_OTLP_ENDPOINT;

  if (!endpoint) {
    logger.info('OTEL_EXPORTER_OTLP_ENDPOINT not set, tracing disabled');
    return;
  }

  try {
    sdk = new NodeSDK({
      resource: resourceFromAttributes({
        [SemanticResourceAttributes.SERVICE_NAME]: serviceName,
        [SemanticResourceAttributes.SERVICE_VERSION]: process.env.npm_package_version || '0.1.0',
      }),
      traceExporter: new OTLPTraceExporter({
        url: endpoint,
      }),
      instrumentations: [
        getNodeAutoInstrumentations({
          // Auto-instrument Express, HTTP, and other Node.js modules
          '@opentelemetry/instrumentation-fs': { enabled: false },
          '@opentelemetry/instrumentation-dns': { enabled: false },
        }),
      ],
    });

    sdk.start();
    logger.info({ endpoint }, 'OpenTelemetry tracing initialized');
  } catch (error) {
    logger.error({ error: error instanceof Error ? error.message : 'Unknown error' }, 'Failed to initialize OpenTelemetry');
  }
}

export async function shutdownTracing() {
  if (sdk) {
    try {
      await sdk.shutdown();
      logger.info('OpenTelemetry tracing shut down');
    } catch (error) {
      logger.error({ error: error instanceof Error ? error.message : 'Unknown error' }, 'Error shutting down OpenTelemetry');
    }
  }
}

// Structured logging with pino

import pino from 'pino';
import { trace } from '@opentelemetry/api';
import { isProduction } from 'distributed-core';
import { loadConfig } from './config.js';

const config = loadConfig();

// pino-pretty is a devDependency only — gate the pretty transport on
// LOG_PRETTY=true so that `npm install --omit=dev && npm start` (the
// standalone install path) doesn't crash trying to require it. Defaults
// to JSON output everywhere; opt-in pretty output for local dev.
const prettyEnabled = process.env.LOG_PRETTY === 'true' && !isProduction();

export const logger = pino({
  level: config.logLevel,
  transport: prettyEnabled
    ? {
        target: 'pino-pretty',
        options: {
          colorize: true,
          translateTime: 'HH:MM:ss Z',
          ignore: 'pid,hostname',
        },
      }
    : undefined,
  formatters: {
    level: (label) => {
      return { level: label };
    },
    log: (object) => {
      // Add trace context to every log
      const span = trace.getActiveSpan();
      if (span) {
        const context = span.spanContext();
        return {
          ...object,
          trace_id: context.traceId,
          span_id: context.spanId,
          trace_flags: context.traceFlags,
        };
      }
      return object;
    },
  },
  timestamp: pino.stdTimeFunctions.isoTime,
});

export default logger;

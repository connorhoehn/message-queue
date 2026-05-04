// Structured logging with pino

import pino from 'pino';
import { trace } from '@opentelemetry/api';
import { loadConfig } from './config.js';

const config = loadConfig();

export const logger = pino({
  level: config.logLevel,
  transport:
    process.env.NODE_ENV !== 'production'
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

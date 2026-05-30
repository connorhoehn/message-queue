// Structured logging — service-runtime baseline + OTEL trace enrichment.

import { trace } from '@opentelemetry/api';
import { createLogger, type Logger } from '@connorhoehn/service-runtime';
import { loadConfig } from './config.js';

const config = loadConfig();

// Per blocker #25 option A (handoff #343, 2026-05-30): adopt the shared
// service-runtime logger as the base — every platform service (gateway,
// platform-api, message-queue) emits the same { service, level, time }
// shape — and wrap it once to keep OTEL trace_id / span_id / trace_flags
// in every log line. service-runtime does not natively enrich OTEL trace
// context; the wrapper below preserves the behavior the prior pino-direct
// logger had via formatters.log so dashboards correlating logs ↔ spans
// keep working unchanged.

const baseLogger = createLogger({
  service: 'message-queue',
  level: config.logLevel,
});

const LOG_METHODS = new Set(['trace', 'debug', 'info', 'warn', 'error', 'fatal']);

function withOtelTraceContext(target: Logger): Logger {
  return new Proxy(target, {
    get(t, prop: string) {
      if (LOG_METHODS.has(prop) && typeof (t as any)[prop] === 'function') {
        return (...args: unknown[]) => {
          const span = trace.getActiveSpan();
          if (!span) {
            (t as any)[prop](...args);
            return;
          }
          const ctx = span.spanContext();
          const child = t.child({
            trace_id: ctx.traceId,
            span_id: ctx.spanId,
            trace_flags: ctx.traceFlags,
          });
          (child as any)[prop](...args);
        };
      }
      return (t as any)[prop];
    },
  }) as Logger;
}

export const logger = withOtelTraceContext(baseLogger);
export default logger;

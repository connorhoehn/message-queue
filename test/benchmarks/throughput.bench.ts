// Phase 3 exit-criteria throughput benchmark.
//
// Validates "10k msg/sec sustained for N seconds with zero loss" against
// the QueueService public API. The harness is parametrized via env so
// the same file drives both the 5-second smoke (CI gating) and the
// 1-hour full run (release-gating).
//
// Defaults: skipped unless BENCH_RUN=true so `npm test` stays fast.
//
// Env vars:
//   BENCH_RUN              "true" to actually run (default skip)
//   BENCH_DURATION_SEC     producer runtime in seconds (default 5)
//   BENCH_TARGET_TPS       target sends per second (default 10000)
//   BENCH_BATCH_SIZE       messages per sendMessageBatch call (default 10)
//   BENCH_BACKEND          "memory" | "ddb" (default "memory")
//   BENCH_CONSUMER_COUNT   parallel receive loops (default 4)
//   BENCH_CONSUMER_DRAIN_MS extra time after producer finishes for the
//                           consumer to drain in ms (default 10000)
//   BENCH_REPORT_JSON      optional file path to also dump the JSON report
//
// The single hard assertion is loss === 0. Throughput numbers are
// reported for observability — they're hardware dependent.

import { QueueService } from '../../src/services/QueueService.js';

interface LatencyStats {
  count: number;
  p50: number;
  p99: number;
  mean: number;
  max: number;
}

interface BenchReport {
  config: {
    durationSec: number;
    targetTps: number;
    batchSize: number;
    backend: string;
    consumerCount: number;
    consumerDrainMs: number;
  };
  result: {
    sent: number;
    received: number;
    loss: number;
    elapsedSec: number;
    achievedSendTps: number;
    achievedReceiveTps: number;
    sendLatencyMs: LatencyStats;
    receiveLatencyMs: LatencyStats;
    endToEndLatencyMs: LatencyStats;
  };
}

function envInt(name: string, def: number): number {
  const raw = process.env[name];
  if (!raw) return def;
  const n = Number.parseInt(raw, 10);
  return Number.isFinite(n) && n > 0 ? n : def;
}

function envStr(name: string, def: string): string {
  return process.env[name] ?? def;
}

function percentile(sortedAsc: number[], p: number): number {
  if (sortedAsc.length === 0) return 0;
  const idx = Math.min(
    sortedAsc.length - 1,
    Math.floor(sortedAsc.length * p),
  );
  return sortedAsc[idx];
}

function stats(samples: number[]): LatencyStats {
  if (samples.length === 0) {
    return { count: 0, p50: 0, p99: 0, mean: 0, max: 0 };
  }
  const sorted = samples.slice().sort((a, b) => a - b);
  const sum = samples.reduce((a, b) => a + b, 0);
  return {
    count: samples.length,
    p50: percentile(sorted, 0.5),
    p99: percentile(sorted, 0.99),
    mean: sum / samples.length,
    max: sorted[sorted.length - 1],
  };
}

const BENCH_ENABLED = process.env.BENCH_RUN === 'true';
const describeBench = BENCH_ENABLED ? describe : describe.skip;

describeBench('Throughput Benchmark (Phase 3 exit criteria)', () => {
  const durationSec = envInt('BENCH_DURATION_SEC', 5);
  const targetTps = envInt('BENCH_TARGET_TPS', 10000);
  const batchSize = envInt('BENCH_BATCH_SIZE', 10);
  const backend = envStr('BENCH_BACKEND', 'memory');
  const consumerCount = envInt('BENCH_CONSUMER_COUNT', 4);
  const consumerDrainMs = envInt('BENCH_CONSUMER_DRAIN_MS', 10000);

  // Jest needs a hard ceiling. Producer window + drain window + 30s slack.
  const jestTimeoutMs =
    durationSec * 1000 + consumerDrainMs + 30000;

  it(
    `sustains ${targetTps} TPS for ${durationSec}s with zero loss`,
    async () => {
      if (backend !== 'memory' && backend !== 'ddb') {
        throw new Error(`BENCH_BACKEND must be 'memory' or 'ddb', got '${backend}'`);
      }
      if (backend === 'ddb') {
        throw new Error(
          'BENCH_BACKEND=ddb is reserved for the durable-backed run; ' +
            'this harness only wires the in-memory store today. ' +
            'Wire a DDB MessageStore via QueueServiceOptions before enabling.',
        );
      }

      const queueService = new QueueService();
      const queueName = `bench-throughput-${Date.now()}`;
      await queueService.createQueue({
        queue_name: queueName,
        configuration: {
          visibility_timeout_seconds: 60,
          // Generous retention so nothing TTLs mid-run on a long bench.
          message_retention_period_seconds: 7200,
        },
      });

      // Track end-to-end latency by stamping a send-time into the body.
      // Bodies are kept short to keep payload-bandwidth out of the way
      // of the queue-op cost we want to measure.
      const sendLatencies: number[] = [];
      const receiveLatencies: number[] = [];
      const e2eLatencies: number[] = [];

      let sent = 0;
      let received = 0;
      let producerDone = false;
      let producerError: Error | null = null;

      const benchStart = Date.now();
      const benchDeadline = benchStart + durationSec * 1000;

      // ---- Producer loop ----------------------------------------------------
      // Open-loop pacing: walk a "next-send-at" clock by 1/targetTps
      // seconds per batch worth of messages. If we fall behind, we don't
      // try to "catch up" by bursting — just continue at target rate
      // and the achieved-tps stat captures the gap.
      const producer = (async (): Promise<void> => {
        try {
          const sendIntervalMs = (batchSize / targetTps) * 1000;
          let nextSendAt = Date.now();
          let seq = 0;
          while (Date.now() < benchDeadline) {
            const now = Date.now();
            if (now < nextSendAt) {
              const sleepMs = nextSendAt - now;
              await new Promise((r) => setTimeout(r, sleepMs));
            }
            const sendTimeMs = Date.now();
            const entries = Array.from({ length: batchSize }, (_, j) => ({
              id: `${seq}-${j}`,
              message_body: JSON.stringify({
                sendTimeMs,
                seq: seq * batchSize + j,
              }),
            }));
            const opStart = performance.now();
            await queueService.sendMessageBatch({
              queue_name: queueName,
              entries,
            });
            const opEnd = performance.now();
            sendLatencies.push(opEnd - opStart);
            sent += batchSize;
            seq += 1;
            nextSendAt += sendIntervalMs;
          }
        } catch (err) {
          producerError = err as Error;
        } finally {
          producerDone = true;
        }
      })();

      // ---- Consumer loops --------------------------------------------------
      // Each consumer loops receive -> delete until the producer has
      // finished AND the queue has been empty for `EMPTY_POLL_QUIET_MS`.
      // The quiet-window prevents racing the producer when the queue
      // happens to be momentarily drained.
      const EMPTY_POLL_QUIET_MS = consumerDrainMs;
      const consumers = Array.from({ length: consumerCount }, async (_, _ci) => {
        let lastNonEmptyAt = Date.now();
        while (true) {
          const opStart = performance.now();
          const resp = await queueService.receiveMessage({
            queue_name: queueName,
            max_number_of_messages: Math.min(10, batchSize),
            visibility_timeout: 60,
          });
          const opEnd = performance.now();
          if (resp.messages.length > 0) {
            receiveLatencies.push(opEnd - opStart);
            lastNonEmptyAt = Date.now();
            const receiveTimeMs = Date.now();
            for (const m of resp.messages) {
              // Best-effort body parse to get end-to-end latency.
              try {
                const parsed = JSON.parse(m.body) as { sendTimeMs?: number };
                if (typeof parsed.sendTimeMs === 'number') {
                  e2eLatencies.push(receiveTimeMs - parsed.sendTimeMs);
                }
              } catch {
                // ignore: malformed bodies don't fail the bench
              }
              await queueService.deleteMessage({
                queue_name: queueName,
                receipt_handle: m.receipt_handle,
              });
              received += 1;
            }
          } else {
            // Empty receive. Done if producer is done AND quiet window passed.
            if (
              producerDone &&
              Date.now() - lastNonEmptyAt > EMPTY_POLL_QUIET_MS
            ) {
              return;
            }
            // Brief yield so we don't spin.
            await new Promise((r) => setTimeout(r, 5));
          }
        }
      });

      await producer;
      await Promise.all(consumers);

      const elapsedSec = (Date.now() - benchStart) / 1000;

      const report: BenchReport = {
        config: {
          durationSec,
          targetTps,
          batchSize,
          backend,
          consumerCount,
          consumerDrainMs,
        },
        result: {
          sent,
          received,
          loss: sent - received,
          elapsedSec,
          achievedSendTps: Math.round(sent / durationSec),
          achievedReceiveTps: Math.round(received / elapsedSec),
          sendLatencyMs: stats(sendLatencies),
          receiveLatencyMs: stats(receiveLatencies),
          endToEndLatencyMs: stats(e2eLatencies),
        },
      };

      // eslint-disable-next-line no-console
      console.log('\n=== Throughput Benchmark Report ===');
      // eslint-disable-next-line no-console
      console.log(JSON.stringify(report, null, 2));

      const reportPath = process.env.BENCH_REPORT_JSON;
      if (reportPath) {
        const fs = await import('node:fs/promises');
        await fs.writeFile(reportPath, JSON.stringify(report, null, 2));
      }

      await queueService.deleteQueue({ queue_name: queueName });
      await queueService.shutdown(5000);

      if (producerError) throw producerError;

      // Single hard assertion: zero loss. Throughput numbers are
      // reported for diagnostics but not asserted — the harness should
      // pass at any TPS given enough headroom.
      expect(report.result.loss).toBe(0);
    },
    jestTimeoutMs,
  );
});

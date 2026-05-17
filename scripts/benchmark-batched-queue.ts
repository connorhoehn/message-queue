// Standalone benchmark: InMemoryBatchedQueue send + receive throughput at
// batch sizes 1, 10, 100, 1000. Writes results to
// docs/benchmarks/batched-queue-baseline.md.
//
// Usage:
//   npx tsx scripts/benchmark-batched-queue.ts

import * as os from 'os';
import * as fs from 'fs';
import * as path from 'path';
import {
  InMemoryBatchedQueue,
  type Envelope,
} from 'distributed-core/messaging-queue';

interface Msg {
  id: string;
  data: string;
}

const BATCH_SIZES = [1, 10, 100, 1000];
const TARGET_MESSAGES = 100_000;

function envelope(id: string): Envelope<Msg> {
  return {
    payload: { id, data: `payload-${id}` },
    enqueuedAtMs: Date.now(),
    deliverAtMs: Date.now(),
  };
}

interface Result {
  batchSize: number;
  opsPerSec: number;
  messagesPerSec: number;
  iterations: number;
  elapsedSec: number;
}

async function benchSend(batchSize: number): Promise<Result> {
  const queue = new InMemoryBatchedQueue<Msg>();
  const iterations = Math.ceil(TARGET_MESSAGES / batchSize);
  const start = performance.now();
  for (let i = 0; i < iterations; i++) {
    const batch = Array.from({ length: batchSize }, (_, j) =>
      envelope(`${i}-${j}`),
    );
    await queue.enqueueBatch(batch);
  }
  const elapsedSec = (performance.now() - start) / 1000;
  return {
    batchSize,
    opsPerSec: Math.floor(iterations / elapsedSec),
    messagesPerSec: Math.floor((iterations * batchSize) / elapsedSec),
    iterations,
    elapsedSec,
  };
}

async function benchReceive(batchSize: number): Promise<Result> {
  const queue = new InMemoryBatchedQueue<Msg>();
  const iterations = Math.ceil(TARGET_MESSAGES / batchSize);

  // Pre-populate. Use 1000-sized enqueues regardless of leaseBatch size so
  // the receive path is isolated from the enqueue path.
  const totalToEnqueue = iterations * batchSize;
  for (let i = 0; i < totalToEnqueue; i += 1000) {
    const n = Math.min(1000, totalToEnqueue - i);
    const batch = Array.from({ length: n }, (_, j) => envelope(`pre-${i + j}`));
    await queue.enqueueBatch(batch);
  }

  const start = performance.now();
  for (let i = 0; i < iterations; i++) {
    const leases = await queue.leaseBatch('worker', {
      maxMessages: batchSize,
      durationMs: 30_000,
      nowMs: Date.now(),
    });
    if (leases.length === 0) break;
    await queue.completeBatch(leases);
  }
  const elapsedSec = (performance.now() - start) / 1000;
  return {
    batchSize,
    opsPerSec: Math.floor(iterations / elapsedSec),
    messagesPerSec: Math.floor((iterations * batchSize) / elapsedSec),
    iterations,
    elapsedSec,
  };
}

function table(name: string, results: Result[]): string {
  const header =
    `| Batch size | Ops/sec (${name} calls) | Messages/sec | Iterations | Elapsed (s) |\n` +
    `| ---: | ---: | ---: | ---: | ---: |`;
  const rows = results.map(
    (r) =>
      `| ${r.batchSize} | ${r.opsPerSec.toLocaleString()} | ${r.messagesPerSec.toLocaleString()} | ${r.iterations.toLocaleString()} | ${r.elapsedSec.toFixed(2)} |`,
  );
  return [header, ...rows].join('\n');
}

async function main(): Promise<void> {
  // Warmup pass so JIT settles.
  await benchSend(100);
  await benchReceive(100);

  const sendResults: Result[] = [];
  for (const bs of BATCH_SIZES) sendResults.push(await benchSend(bs));

  const recvResults: Result[] = [];
  for (const bs of BATCH_SIZES) recvResults.push(await benchReceive(bs));

  const cpu = os.cpus()[0];
  const machine = [
    `**Date:** ${new Date().toISOString().slice(0, 10)}`,
    `**Platform:** ${os.platform()} ${os.arch()}`,
    `**CPU:** ${cpu.model} (${os.cpus().length} cores)`,
    `**Memory:** ${Math.round(os.totalmem() / 1024 / 1024 / 1024)} GB`,
    `**Node:** ${process.version}`,
    `**distributed-core:** pinned in package.json`,
  ].join('\n');

  const body = `# InMemoryBatchedQueue baseline

Single-node baseline for \`InMemoryBatchedQueue\` from \`distributed-core/messaging-queue\`.
Each row is ~${TARGET_MESSAGES.toLocaleString()} messages total. Future PRs
can diff against this to catch regressions.

${machine}

## Send (\`enqueueBatch\`)

${table('enqueueBatch', sendResults)}

## Receive (\`leaseBatch\` + \`completeBatch\`)

${table('leaseBatch+completeBatch', recvResults)}

## How to reproduce

\`\`\`bash
npx tsx scripts/benchmark-batched-queue.ts
\`\`\`

Throughput is hardware-dependent; record the machine specs above when
regenerating. The script tunes iterations to keep total work near
~${TARGET_MESSAGES.toLocaleString()} messages so smaller batch sizes pay
their per-call overhead in full.
`;

  const outPath = path.resolve('docs/benchmarks/batched-queue-baseline.md');
  fs.writeFileSync(outPath, body);
  console.log(`Wrote ${outPath}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

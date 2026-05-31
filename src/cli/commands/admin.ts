// CLI commands for admin operations

import { Command } from 'commander';
import { httpGet, httpGetText } from '../client.js';

interface QueueAttributes {
  attributes: {
    ApproximateNumberOfMessages?: string;
    ApproximateNumberOfMessagesNotVisible?: string;
    ApproximateNumberOfMessagesDelayed?: string;
    ApproximateNumberOfMessagesInDLQ?: string;
  };
}

interface QueueHealth {
  total_messages: number;
  in_flight_messages: number;
  oldest_message_age_seconds: number;
}

export interface QueueRow {
  name: string;
  available: number;
  inFlight: number;
  delayed: number;
  dlqDepth: number;
  oldestAgeSec: number;
}

export interface QueueTotals {
  available: number;
  inFlight: number;
  delayed: number;
  dlqDepth: number;
}

export interface RatePair {
  sent: number;
  recv: number;
}

export function computeQueueTotals(rows: QueueRow[]): QueueTotals {
  return rows.reduce(
    (acc, r) => ({
      available: acc.available + r.available,
      inFlight: acc.inFlight + r.inFlight,
      delayed: acc.delayed + r.delayed,
      dlqDepth: acc.dlqDepth + r.dlqDepth,
    }),
    { available: 0, inFlight: 0, delayed: 0, dlqDepth: 0 },
  );
}

export function filterNonEmpty(rows: QueueRow[]): QueueRow[] {
  return rows.filter(
    (r) => r.available > 0 || r.inFlight > 0 || r.delayed > 0 || r.dlqDepth > 0,
  );
}

export function truncateName(name: string, maxLen: number): string {
  return name.length > maxLen ? name.substring(0, maxLen - 3) + '...' : name;
}

export function formatSingleQueueView(row: QueueRow, rate: RatePair): string {
  return [
    `=== Queue: ${row.name} ===`,
    '',
    `Depth (available):    ${row.available}`,
    `In-Flight:            ${row.inFlight}`,
    `Delayed:              ${row.delayed}`,
    `DLQ Depth:            ${row.dlqDepth}`,
    `Oldest Message Age:   ${row.oldestAgeSec.toFixed(0)}s`,
    `Sent /sec (global):   ${rate.sent.toFixed(2)}`,
    `Recv /sec (global):   ${rate.recv.toFixed(2)}`,
  ].join('\n');
}

export function formatAggregateHeader(
  rows: QueueRow[],
  totals: QueueTotals,
  rate: RatePair,
): string {
  return [
    '=== Message Queue Service Stats ===',
    '',
    `Total Queues:         ${rows.length}`,
    `Messages Available:   ${totals.available}`,
    `Messages In-Flight:   ${totals.inFlight}`,
    `Messages Delayed:     ${totals.delayed}`,
    `DLQ Depth (total):    ${totals.dlqDepth}`,
    `Sent /sec (sampled):  ${rate.sent.toFixed(2)}`,
    `Recv /sec (sampled):  ${rate.recv.toFixed(2)}`,
  ].join('\n');
}

export function formatPerQueueTable(rows: QueueRow[]): string {
  const lines: string[] = [
    '',
    '=== Per-Queue ===',
    '',
    'Queue'.padEnd(36) +
      'Avail'.padEnd(8) +
      'InFlt'.padEnd(8) +
      'Delay'.padEnd(8) +
      'DLQ'.padEnd(8) +
      'OldestAge',
    '-'.repeat(75),
  ];
  for (const r of rows) {
    lines.push(
      truncateName(r.name, 34).padEnd(36) +
        String(r.available).padEnd(8) +
        String(r.inFlight).padEnd(8) +
        String(r.delayed).padEnd(8) +
        String(r.dlqDepth).padEnd(8) +
        `${r.oldestAgeSec.toFixed(0)}s`,
    );
  }
  return lines.join('\n');
}

export function parseCounter(
  metricsText: string,
  name: string,
  labels?: Record<string, string>,
): number {
  const lines = metricsText.split('\n');
  for (const line of lines) {
    if (line.startsWith('#') || !line.startsWith(name)) continue;
    const after = line.charAt(name.length);
    if (after !== '' && after !== ' ' && after !== '\t' && after !== '{') continue;
    if (labels) {
      const matches = Object.entries(labels).every(([k, v]) => line.includes(`${k}="${v}"`));
      if (!matches) continue;
    }
    const match = line.match(/\s+([\d.eE+-]+)$/);
    if (match) return parseFloat(match[1]);
  }
  return 0;
}

async function fetchRow(queueName: string): Promise<QueueRow | null> {
  try {
    const [attrs, health] = await Promise.all([
      httpGet(`/api/v1/queues/${queueName}/attributes`) as Promise<QueueAttributes>,
      httpGet(`/api/v1/queues/${queueName}/health`).catch(() => null) as Promise<QueueHealth | null>,
    ]);
    return {
      name: queueName,
      available: Number(attrs.attributes.ApproximateNumberOfMessages) || 0,
      inFlight: Number(attrs.attributes.ApproximateNumberOfMessagesNotVisible) || 0,
      delayed: Number(attrs.attributes.ApproximateNumberOfMessagesDelayed) || 0,
      dlqDepth: Number(attrs.attributes.ApproximateNumberOfMessagesInDLQ) || 0,
      oldestAgeSec: health?.oldest_message_age_seconds ?? 0,
    };
  } catch {
    return null;
  }
}

export const adminCommand = new Command('admin')
  .description('Administrative commands')
  .addCommand(
    new Command('stats')
      .description('Show service or per-queue statistics')
      .option('--queue <name>', 'Restrict output to a single queue')
      .action(async (opts: { queue?: string }) => {
        try {
          const queuesResponse = (await httpGet('/api/v1/queues')) as { queues: string[] };
          const targetQueues = opts.queue
            ? queuesResponse.queues.filter((q) => q === opts.queue)
            : queuesResponse.queues;

          if (opts.queue && targetQueues.length === 0) {
            console.error(`Queue '${opts.queue}' not found`);
            process.exit(1);
          }

          // Two metrics samples spaced ~1s apart to estimate /sec rates.
          const m1 = await httpGetText('/metrics');
          const t1 = Date.now();
          await new Promise((r) => setTimeout(r, 1000));
          const m2 = await httpGetText('/metrics');
          const elapsedSec = (Date.now() - t1) / 1000;

          // The /metrics surface exposes global counters only (no per-queue
          // labels), so per-queue mode shows the global rate annotated as
          // such rather than fabricating a per-queue number.
          const sentRate =
            (parseCounter(m2, 'messages_sent_total') -
              parseCounter(m1, 'messages_sent_total')) /
            elapsedSec;
          const recvRate =
            (parseCounter(m2, 'messages_received_total') -
              parseCounter(m1, 'messages_received_total')) /
            elapsedSec;

          const rows: QueueRow[] = [];
          for (const queueName of targetQueues) {
            const row = await fetchRow(queueName);
            if (row) rows.push(row);
          }

          const rate: RatePair = { sent: sentRate, recv: recvRate };

          if (opts.queue) {
            console.log(formatSingleQueueView(rows[0], rate));
            return;
          }

          const totals = computeQueueTotals(rows);
          console.log(formatAggregateHeader(rows, totals, rate));

          const nonEmpty = filterNonEmpty(rows);
          if (nonEmpty.length > 0) {
            console.log(formatPerQueueTable(nonEmpty));
          }
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      }),
  );

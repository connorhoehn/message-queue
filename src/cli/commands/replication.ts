// hub#1011 — CLI wrapper for the cross-DC replication admin surface.
//
//   mq replication status [pair]   — GET  /api/v1/admin/replication/status
//   mq replication start <pair>    — POST /api/v1/admin/replication/start
//   mq replication stop  <pair>    — POST /api/v1/admin/replication/stop
//
// `pair` is `<source_cluster_id>:<target_cluster_id>` (the same key shape
// emitted by `pairKey()` in `src/services/CrossDCReplication.ts`).

import { Command } from 'commander';
import { httpGet, httpPost } from '../client.js';

interface ReplicationStats {
  partition: string;
  lag: number;
  opaque: boolean;
}

interface ReplicationStatus {
  source_cluster_id: string;
  target_cluster_id: string;
  active: boolean;
  policy?: { name?: string };
  queues: string[];
  lag_ms: number;
  last_mutation_at: number | null;
  stats: ReplicationStats[];
}

interface StatusResponse {
  pairs: ReplicationStatus[];
}

export function parsePair(input: string): {
  source_cluster_id: string;
  target_cluster_id: string;
} {
  const idx = input.indexOf(':');
  if (idx < 1 || idx >= input.length - 1) {
    throw new Error(
      `Pair must be formatted as <source_cluster_id>:<target_cluster_id> (got "${input}")`,
    );
  }
  return {
    source_cluster_id: input.slice(0, idx),
    target_cluster_id: input.slice(idx + 1),
  };
}

export function formatStatuses(pairs: ReplicationStatus[]): string {
  if (pairs.length === 0) return 'no pairs configured';
  const lines: string[] = [];
  for (const p of pairs) {
    lines.push('---');
    lines.push(`pair:            ${p.source_cluster_id}:${p.target_cluster_id}`);
    lines.push(`active:          ${p.active}`);
    lines.push(`queues:          ${p.queues.length > 0 ? p.queues.join(', ') : '(none)'}`);
    lines.push(`policy:          ${p.policy?.name ?? '(default)'}`);
    lines.push(`lag_ms:          ${p.lag_ms}`);
    lines.push(
      `last_mutation:   ${
        p.last_mutation_at !== null ? new Date(p.last_mutation_at).toISOString() : '(none)'
      }`,
    );
    if (p.stats.length > 0) {
      lines.push('stats:');
      for (const s of p.stats) {
        lines.push(`  partition=${s.partition} lag=${s.lag}${s.opaque ? ' (opaque)' : ''}`);
      }
    }
  }
  return lines.join('\n');
}

function fail(err: unknown): never {
  console.error('Error:', err instanceof Error ? err.message : err);
  process.exit(1);
}

export const replicationCommand = new Command('replication')
  .description('Cross-DC replication admin (hub#1011)')
  .addCommand(
    new Command('status')
      .description('Show replication status for all pairs (or one selector)')
      .argument('[pair]', 'optional <source>:<target> selector')
      .action(async (pair?: string) => {
        try {
          let path = '/api/v1/admin/replication/status';
          if (pair) {
            const { source_cluster_id, target_cluster_id } = parsePair(pair);
            const q = new URLSearchParams({ source_cluster_id, target_cluster_id });
            path += `?${q.toString()}`;
          }
          const resp = (await httpGet(path)) as StatusResponse;
          console.log(formatStatuses(resp.pairs));
        } catch (err) {
          fail(err);
        }
      }),
  )
  .addCommand(
    new Command('start')
      .description('Start replication for a pair')
      .argument('<pair>', '<source>:<target>')
      .action(async (pair: string) => {
        try {
          const body = parsePair(pair);
          const status = (await httpPost(
            '/api/v1/admin/replication/start',
            body,
          )) as ReplicationStatus;
          console.log(formatStatuses([status]));
        } catch (err) {
          fail(err);
        }
      }),
  )
  .addCommand(
    new Command('stop')
      .description('Stop replication for a pair (idempotent)')
      .argument('<pair>', '<source>:<target>')
      .action(async (pair: string) => {
        try {
          const body = parsePair(pair);
          const status = (await httpPost(
            '/api/v1/admin/replication/stop',
            body,
          )) as ReplicationStatus;
          console.log(formatStatuses([status]));
        } catch (err) {
          fail(err);
        }
      }),
  );

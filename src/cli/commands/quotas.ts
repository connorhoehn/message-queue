// P5.1 — CLI for per-client quota administration.
//
//   mq quotas list                                    — list all quotas
//   mq quotas get <client-id>                         — fetch one
//   mq quotas set <client-id> --produce <n> --consume <n> [--storage <bytes>]
//   mq quotas delete <client-id>                      — clear
//
// Per-queue rate limits are NOT supported (the upstream
// `InMemoryQuotaManager` in distributed-core models quotas per
// identity / client, not per-queue). If per-queue quotas become a
// platform need, file a feature request against distributed-core.

import { Command } from 'commander';
import { httpGet, httpPut, httpDelete } from '../client.js';

export interface QuotaLimits {
  produceMsgsPerSec?: number;
  consumeMsgsPerSec?: number;
  storageBytes?: number;
  produceBurst?: number;
  consumeBurst?: number;
}

export interface QuotaRow {
  identity?: string;
  client_id?: string;
  limits: QuotaLimits;
  usage?: {
    produceTokensAvailable: number | null;
    consumeTokensAvailable: number | null;
    storageBytes: number;
  };
}

export interface QuotaSetOpts {
  produce?: number;
  consume?: number;
  storage?: number;
  produceBurst?: number;
  consumeBurst?: number;
}

export function printRow(row: QuotaRow): string {
  const id = row.identity ?? row.client_id ?? '(unknown)';
  const lines: string[] = [];
  lines.push(`client_id:        ${id}`);
  lines.push(`produce/sec:      ${row.limits.produceMsgsPerSec ?? '(uncapped)'}`);
  lines.push(`consume/sec:      ${row.limits.consumeMsgsPerSec ?? '(uncapped)'}`);
  lines.push(`storage bytes:    ${row.limits.storageBytes ?? '(uncapped)'}`);
  if (row.limits.produceBurst !== undefined) {
    lines.push(`produce burst:    ${row.limits.produceBurst}`);
  }
  if (row.limits.consumeBurst !== undefined) {
    lines.push(`consume burst:    ${row.limits.consumeBurst}`);
  }
  if (row.usage) {
    lines.push(
      `  usage:          produceTokens=${row.usage.produceTokensAvailable ?? 'n/a'} ` +
        `consumeTokens=${row.usage.consumeTokensAvailable ?? 'n/a'} ` +
        `storage=${row.usage.storageBytes}B`,
    );
  }
  return lines.join('\n');
}

export function buildLimitsFromOpts(opts: QuotaSetOpts): QuotaLimits {
  const limits: QuotaLimits = {};
  if (opts.produce !== undefined) limits.produceMsgsPerSec = opts.produce;
  if (opts.consume !== undefined) limits.consumeMsgsPerSec = opts.consume;
  if (opts.storage !== undefined) limits.storageBytes = opts.storage;
  if (opts.produceBurst !== undefined) limits.produceBurst = opts.produceBurst;
  if (opts.consumeBurst !== undefined) limits.consumeBurst = opts.consumeBurst;
  return limits;
}

export const quotasCommand = new Command('quotas')
  .description('Per-client quota administration (P5.1)')
  .addCommand(
    new Command('list')
      .description('List all configured quotas')
      .action(async () => {
        try {
          const { quotas } = (await httpGet('/api/v1/admin/quotas')) as {
            quotas: Record<string, QuotaRow> | QuotaRow[];
          };
          const rows = Array.isArray(quotas)
            ? quotas
            : Object.entries(quotas).map(([identity, row]) => ({ ...row, identity }));
          if (rows.length === 0) {
            console.log('(no quotas configured)');
            return;
          }
          for (const row of rows) {
            console.log('---');
            console.log(printRow(row));
          }
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      }),
  )
  .addCommand(
    new Command('get')
      .description("Fetch a single client's quota")
      .argument('<clientId>')
      .action(async (clientId: string) => {
        try {
          const row = (await httpGet(
            `/api/v1/admin/quotas/${encodeURIComponent(clientId)}`,
          )) as QuotaRow;
          console.log(printRow(row));
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      }),
  )
  .addCommand(
    new Command('set')
      .description("Set or update a client's quota limits")
      .argument('<clientId>')
      .option('--produce <n>', 'produce messages per second', (v) => Number(v))
      .option('--consume <n>', 'consume messages per second', (v) => Number(v))
      .option('--storage <bytes>', 'storage bytes cap', (v) => Number(v))
      .option('--produce-burst <n>', 'produce burst capacity', (v) => Number(v))
      .option('--consume-burst <n>', 'consume burst capacity', (v) => Number(v))
      .action(
        async (clientId: string, opts: QuotaSetOpts) => {
          const limits = buildLimitsFromOpts(opts);

          if (Object.keys(limits).length === 0) {
            console.error(
              'At least one of --produce, --consume, --storage, --produce-burst, ' +
                '--consume-burst is required.',
            );
            process.exit(1);
          }
          try {
            await httpPut(
              `/api/v1/admin/quotas/${encodeURIComponent(clientId)}`,
              limits,
            );
            console.log(`Quota set for client '${clientId}'.`);
          } catch (err) {
            console.error('Error:', err instanceof Error ? err.message : err);
            process.exit(1);
          }
        },
      ),
  )
  .addCommand(
    new Command('delete')
      .description("Clear a client's quota")
      .argument('<clientId>')
      .action(async (clientId: string) => {
        try {
          await httpDelete(
            `/api/v1/admin/quotas/${encodeURIComponent(clientId)}`,
          );
          console.log(`Quota cleared for client '${clientId}'.`);
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      }),
  );

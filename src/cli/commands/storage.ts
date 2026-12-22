// CLI commands that work on the storage table directly, not through the service

import { Command, InvalidArgumentError } from 'commander';
import type { DeletedQueueCleanupReport } from '../../storage/delivery/deletedQueueCleanup.js';

type Position = NonNullable<DeletedQueueCleanupReport['next']>;

export function encodePosition({ pk, sk }: Position): string {
  return Buffer.from(JSON.stringify([pk, sk])).toString('base64url');
}

export function parsePosition(value: string): Position {
  try {
    const [pk, sk] = JSON.parse(Buffer.from(value, 'base64url').toString('utf8'));
    if (typeof pk === 'string' && pk && typeof sk === 'string' && sk) return { pk, sk };
  } catch {
    // reported below
  }
  throw new InvalidArgumentError('Use the value an earlier run printed.');
}

export function parseRowLimit(value: string): number {
  const rows = Number(value);
  if (!Number.isSafeInteger(rows) || rows < 1) {
    throw new InvalidArgumentError('Use a whole number above 0.');
  }
  return rows;
}

export function formatCleanupReport(report: DeletedQueueCleanupReport, apply: boolean): string[] {
  const rows = report.queues.reduce((sum, queue) => sum + queue.rows, 0);
  const lines = report.queues.map((q) => `  ${q.name} (${q.generation}): ${q.rows} rows`);
  lines.push(
    `${apply ? 'Removed' : 'Would remove'} ${rows} rows of ${report.queues.length} deleted queues; read ${report.read} rows.`,
  );
  if (report.unrecognised) {
    lines.push(`Left ${report.unrecognised} rows this version does not recognise.`);
  }
  if (report.next) {
    lines.push(`The table is not finished. Continue with: --from ${encodePosition(report.next)}`);
  }
  if (!apply && rows) lines.push('Nothing was changed. Run again with --apply to remove them.');
  return lines;
}

export const storageCommand = new Command('storage').description(
  'Maintain the storage table (talks to DynamoDB, not to the service)',
);

storageCommand
  .command('clean-deleted-queues')
  .description(
    'Find rows that deleted ddb-v2 queues left behind, and remove them with --apply. Safe while the service runs. ' +
      'Uses MESSAGE_QUEUE_DELIVERY_TABLE, AWS_REGION and DYNAMODB_ENDPOINT.',
  )
  .option('--apply', 'Remove the rows; without it the command only counts them')
  .option('--max-rows <rows>', 'Stop after reading this many rows', parseRowLimit, 100_000)
  .option('--from <position>', 'Continue where an earlier run stopped', parsePosition)
  .action(async (opts: { apply?: boolean; maxRows: number; from?: Position }) => {
    const apply = opts.apply ?? false;
    const interrupt = new AbortController();
    process.once('SIGINT', () => interrupt.abort());
    process.once('SIGTERM', () => interrupt.abort());
    let last: DeletedQueueCleanupReport | undefined;
    let close: (() => Promise<void>) | undefined;
    try {
      // Loaded here so the other commands do not pay for the AWS client.
      const { openDeliveryStore } = await import('../../storage/delivery/openDeliveryStore.js');
      const { cleanupDeletedQueues } = await import('../../storage/delivery/deletedQueueCleanup.js');
      const storage = await openDeliveryStore();
      close = storage.shutdown;
      last = await cleanupDeletedQueues({
        client: storage.client,
        tableName: storage.tableName,
        apply,
        maxRows: opts.maxRows,
        from: opts.from,
        signal: interrupt.signal,
        onPage: (report) => (last = report),
      });
    } catch (error) {
      console.error(interrupt.signal.aborted ? 'Interrupted.' : `Error: ${(error as Error).message}`);
      process.exitCode = 1;
    } finally {
      await close?.();
      if (last) for (const line of formatCleanupReport(last, apply)) console.log(line);
    }
  });

// CLI commands for queue operations

import { Command } from 'commander';
import { httpGet, httpPost, httpDelete } from '../client.js';

export interface CreateQueueOpts {
  fifo?: boolean;
  visibilityTimeout: string;
  retentionPeriod: string;
  delay: string;
}

export interface CreateQueuePayload {
  queue_name: string;
  configuration: {
    fifo_queue: boolean;
    visibility_timeout_seconds: number;
    message_retention_period_seconds: number;
    delay_seconds: number;
  };
}

export function buildListPath(prefix?: string): string {
  return prefix ? `/api/v1/queues?prefix=${prefix}` : '/api/v1/queues';
}

export function buildCreatePayload(name: string, opts: CreateQueueOpts): CreateQueuePayload {
  return {
    queue_name: name,
    configuration: {
      fifo_queue: opts.fifo || false,
      visibility_timeout_seconds: parseInt(opts.visibilityTimeout, 10),
      message_retention_period_seconds: parseInt(opts.retentionPeriod, 10),
      delay_seconds: parseInt(opts.delay, 10),
    },
  };
}

export function formatQueueList(queues: string[]): string[] {
  if (queues.length === 0) {
    return ['No queues found'];
  }
  const lines: string[] = ['Queues:'];
  for (const queue of queues) {
    lines.push(`  - ${queue}`);
  }
  return lines;
}

export const queuesCommand = new Command('queues')
  .description('Manage queues')
  .addCommand(
    new Command('list')
      .description('List all queues')
      .option('--prefix <prefix>', 'Filter by prefix')
      .action(async (options) => {
        try {
          const response = (await httpGet(buildListPath(options.prefix))) as { queues: string[] };
          for (const line of formatQueueList(response.queues)) {
            console.log(line);
          }
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('create')
      .description('Create a new queue')
      .argument('<name>', 'Queue name')
      .option('--fifo', 'Create FIFO queue')
      .option('--visibility-timeout <seconds>', 'Visibility timeout in seconds', '30')
      .option('--retention-period <seconds>', 'Message retention period in seconds', '345600')
      .option('--delay <seconds>', 'Default delay for messages in seconds', '0')
      .action(async (name, options) => {
        try {
          const response = await httpPost('/api/v1/queues', buildCreatePayload(name, options));
          console.log('Queue created:', JSON.stringify(response, null, 2));
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('delete')
      .description('Delete a queue')
      .argument('<name>', 'Queue name')
      .action(async (name) => {
        try {
          await httpDelete(`/api/v1/queues/${name}`);
          console.log(`Queue "${name}" deleted`);
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('describe')
      .description('Get queue attributes')
      .argument('<name>', 'Queue name')
      .action(async (name) => {
        try {
          const response = await httpGet(`/api/v1/queues/${name}/attributes`);
          console.log('Queue attributes:', JSON.stringify(response, null, 2));
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  );

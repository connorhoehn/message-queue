// CLI commands for queue operations

import { Command } from 'commander';
import { httpGet, httpPost, httpDelete } from '../client.js';

export const queuesCommand = new Command('queues')
  .description('Manage queues')
  .addCommand(
    new Command('list')
      .description('List all queues')
      .option('--prefix <prefix>', 'Filter by prefix')
      .action(async (options) => {
        try {
          const path = options.prefix
            ? `/api/v1/queues?prefix=${options.prefix}`
            : '/api/v1/queues';
          const response = (await httpGet(path)) as { queues: string[] };
          if (response.queues.length === 0) {
            console.log('No queues found');
          } else {
            console.log('Queues:');
            for (const queue of response.queues) {
              console.log(`  - ${queue}`);
            }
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
          const response = await httpPost('/api/v1/queues', {
            queue_name: name,
            configuration: {
              fifo_queue: options.fifo || false,
              visibility_timeout_seconds: parseInt(options.visibilityTimeout, 10),
              message_retention_period_seconds: parseInt(options.retentionPeriod, 10),
              delay_seconds: parseInt(options.delay, 10),
            },
          });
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
  )
  .addCommand(
    new Command('inspect')
      .description('Inspect queue internals')
      .argument('<name>', 'Queue name')
      .action(async (name) => {
        try {
          const response = await httpGet(`/api/v1/queues/${name}/inspect`);
          console.log('Queue inspection:', JSON.stringify(response, null, 2));
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('pause')
      .description('Pause message delivery for a queue')
      .argument('<name>', 'Queue name')
      .action(async (name) => {
        try {
          await httpPost(`/api/v1/queues/${name}/pause`, {});
          console.log(`Queue "${name}" paused`);
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('resume')
      .description('Resume message delivery for a queue')
      .argument('<name>', 'Queue name')
      .action(async (name) => {
        try {
          await httpPost(`/api/v1/queues/${name}/resume`, {});
          console.log(`Queue "${name}" resumed`);
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  );

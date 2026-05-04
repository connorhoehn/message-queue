// CLI commands for dead-letter queue operations

import { Command } from 'commander';
import { httpGet, httpPost } from '../client.js';

export const dlqCommand = new Command('dlq')
  .description('Manage dead-letter queues')
  .addCommand(
    new Command('list')
      .description('List queues configured as DLQs')
      .action(async () => {
        try {
          const response = (await httpGet('/api/v1/queues')) as { queues: string[] };
          const dlqQueues = response.queues.filter((q) => q.includes('dlq') || q.includes('DLQ'));

          if (dlqQueues.length === 0) {
            console.log('No DLQ queues found (hint: queues containing "dlq" or "DLQ")');
          } else {
            console.log('Dead-letter queues:');
            for (const queue of dlqQueues) {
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
    new Command('inspect')
      .description('Inspect messages in a DLQ')
      .argument('<queue>', 'DLQ name')
      .option('--limit <count>', 'Maximum messages to inspect', '10')
      .action(async (queue, options) => {
        try {
          const limit = parseInt(options.limit, 10);
          const messages = [];

          for (let i = 0; i < limit; i++) {
            const response = (await httpGet(
              `/api/v1/queues/${queue}/messages?maxMessages=1`
            )) as { messages: unknown[] };

            if (response.messages.length === 0) break;
            messages.push(response.messages[0]);
          }

          if (messages.length === 0) {
            console.log('No messages in DLQ');
          } else {
            console.log(`Inspected ${messages.length} message(s):`);
            console.log(JSON.stringify(messages, null, 2));
          }
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('redrive')
      .description('Redrive messages from DLQ to source queue')
      .argument('<dlq>', 'DLQ name')
      .option('--to <queue>', 'Target queue (required)')
      .option('--max-messages <count>', 'Maximum messages to redrive', '100')
      .action(async (dlq, options) => {
        try {
          if (!options.to) {
            console.error('Error: --to <queue> is required');
            process.exit(1);
          }

          const response = await httpPost(`/api/v1/queues/${dlq}/redrive`, {
            target_queue_name: options.to,
            max_messages: parseInt(options.maxMessages, 10),
          });

          console.log('Redrive completed:', JSON.stringify(response, null, 2));
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  );

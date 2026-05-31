// CLI commands for dead-letter queue operations

import { Command } from 'commander';
import { httpGet, httpPost } from '../client.js';

export interface RedrivePayload {
  target_queue_name: string;
  max_messages: number;
}

export function filterDlqQueues(queues: string[]): string[] {
  return queues.filter((q) => q.includes('dlq') || q.includes('DLQ'));
}

export function formatDlqList(dlqQueues: string[]): string[] {
  if (dlqQueues.length === 0) {
    return ['No DLQ queues found (hint: queues containing "dlq" or "DLQ")'];
  }
  const lines: string[] = ['Dead-letter queues:'];
  for (const queue of dlqQueues) {
    lines.push(`  - ${queue}`);
  }
  return lines;
}

export function buildRedrivePayload(targetQueue: string, maxMessages: string): RedrivePayload {
  return {
    target_queue_name: targetQueue,
    max_messages: parseInt(maxMessages, 10),
  };
}

export const dlqCommand = new Command('dlq')
  .description('Manage dead-letter queues')
  .addCommand(
    new Command('list')
      .description('List queues configured as DLQs')
      .action(async () => {
        try {
          const response = (await httpGet('/api/v1/queues')) as { queues: string[] };
          for (const line of formatDlqList(filterDlqQueues(response.queues))) {
            console.log(line);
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

          const response = await httpPost(
            `/api/v1/queues/${dlq}/redrive`,
            buildRedrivePayload(options.to, options.maxMessages)
          );

          console.log('Redrive completed:', JSON.stringify(response, null, 2));
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  );

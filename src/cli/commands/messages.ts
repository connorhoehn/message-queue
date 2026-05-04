// CLI commands for message operations

import { Command } from 'commander';
import { httpGet, httpPost, httpDelete } from '../client.js';

export const messagesCommand = new Command('messages')
  .description('Manage messages')
  .addCommand(
    new Command('send')
      .description('Send a message to a queue')
      .argument('<queue>', 'Queue name')
      .argument('<body>', 'Message body')
      .option('--delay <seconds>', 'Delay in seconds')
      .option('--group-id <id>', 'Message group ID (for FIFO queues)')
      .option('--dedup-id <id>', 'Deduplication ID (for FIFO queues)')
      .action(async (queue, body, options) => {
        try {
          const request: Record<string, unknown> = {
            message_body: body,
          };
          if (options.delay) request.delay_seconds = parseInt(options.delay, 10);
          if (options.groupId) request.message_group_id = options.groupId;
          if (options.dedupId) request.message_deduplication_id = options.dedupId;

          const response = await httpPost(`/api/v1/queues/${queue}/messages`, request);
          console.log('Message sent:', JSON.stringify(response, null, 2));
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('receive')
      .description('Receive messages from a queue')
      .argument('<queue>', 'Queue name')
      .option('--max-messages <count>', 'Maximum number of messages', '1')
      .option('--visibility-timeout <seconds>', 'Visibility timeout')
      .option('--wait-time <seconds>', 'Long polling wait time')
      .action(async (queue, options) => {
        try {
          const params = new URLSearchParams();
          if (options.maxMessages) params.set('maxMessages', options.maxMessages);
          if (options.visibilityTimeout)
            params.set('visibilityTimeout', options.visibilityTimeout);
          if (options.waitTime) params.set('waitTimeSeconds', options.waitTime);

          const path = `/api/v1/queues/${queue}/messages?${params.toString()}`;
          const response = (await httpGet(path)) as { messages: unknown[] };

          if (response.messages.length === 0) {
            console.log('No messages available');
          } else {
            console.log(`Received ${response.messages.length} message(s):`);
            console.log(JSON.stringify(response.messages, null, 2));
          }
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('delete')
      .description('Delete a message from a queue')
      .argument('<queue>', 'Queue name')
      .argument('<receipt-handle>', 'Receipt handle')
      .action(async (queue, receiptHandle) => {
        try {
          await httpDelete(`/api/v1/queues/${queue}/messages/${receiptHandle}`);
          console.log('Message deleted');
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('purge')
      .description('Purge all messages from a queue')
      .argument('<queue>', 'Queue name')
      .action(async (queue) => {
        try {
          await httpPost(`/api/v1/queues/${queue}/purge`, {});
          console.log(`Queue "${queue}" purged`);
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  );

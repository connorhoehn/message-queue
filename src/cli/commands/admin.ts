// CLI commands for admin operations

import { Command } from 'commander';
import { httpGet } from '../client.js';

export const adminCommand = new Command('admin')
  .description('Administrative commands')
  .addCommand(
    new Command('stats')
      .description('Show service overview and statistics')
      .action(async () => {
        try {
          // Get queues
          const queuesResponse = (await httpGet('/api/v1/queues')) as { queues: string[] };
          const totalQueues = queuesResponse.queues.length;

          // Get metrics
          const metricsText = (await httpGet('/metrics')) as string;
          const metricsLines = metricsText.split('\n');

          const parseMetric = (name: string): number => {
            const line = metricsLines.find((l) => l.startsWith(name) && !l.startsWith('#'));
            if (!line) return 0;
            const match = line.match(/\s+(\d+)$/);
            return match ? parseInt(match[1], 10) : 0;
          };

          const messagesSent = parseMetric('messages_sent_total');
          const messagesReceived = parseMetric('messages_received_total');
          const messagesDeleted = parseMetric('messages_deleted_total');
          const messagesInFlight = parseMetric('messages_in_flight');
          const queuesCreated = parseMetric('queues_created_total');
          const queuesDeleted = parseMetric('queues_deleted_total');

          // Get DLQ count
          const dlqQueues = queuesResponse.queues.filter(
            (q) => q.includes('dlq') || q.includes('DLQ')
          );

          console.log('=== Message Queue Service Stats ===\n');
          console.log(`Total Queues:        ${totalQueues}`);
          console.log(`DLQ Queues:          ${dlqQueues.length}`);
          console.log(`Queues Created:      ${queuesCreated}`);
          console.log(`Queues Deleted:      ${queuesDeleted}`);
          console.log('');
          console.log(`Messages Sent:       ${messagesSent}`);
          console.log(`Messages Received:   ${messagesReceived}`);
          console.log(`Messages Deleted:    ${messagesDeleted}`);
          console.log(`Messages In-Flight:  ${messagesInFlight}`);
          console.log('');

          // Health check
          const healthResponse = (await httpGet('/health')) as { status: string };
          console.log(`Service Status:      ${healthResponse.status}`);

          // Warnings
          if (dlqQueues.length > 5) {
            console.log('\n⚠️  Warning: High number of DLQ queues detected');
          }
          if (messagesInFlight > 1000) {
            console.log('\n⚠️  Warning: High number of in-flight messages');
          }
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  );

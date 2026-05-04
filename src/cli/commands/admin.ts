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
          const queuesCreated = parseMetric('queues_created_total');
          const queuesDeleted = parseMetric('queues_deleted_total');

          // Get DLQ count
          const dlqQueues = queuesResponse.queues.filter(
            (q) => q.includes('dlq') || q.includes('DLQ')
          );

          // Get per-queue message counts
          interface QueueAttributes {
            attributes: {
              ApproximateNumberOfMessages: string;
              ApproximateNumberOfMessagesNotVisible: string;
              ApproximateNumberOfMessagesDelayed?: string;
            };
          }

          let totalMessages = 0;
          let totalInFlight = 0;
          let totalDelayed = 0;
          const queueStats: Array<{ name: string; available: number; inFlight: number; delayed: number }> = [];

          for (const queueName of queuesResponse.queues) {
            try {
              const attrs = (await httpGet(`/api/v1/queues/${queueName}/attributes`)) as QueueAttributes;
              const available = Number(attrs.attributes.ApproximateNumberOfMessages) || 0;
              const inFlight = Number(attrs.attributes.ApproximateNumberOfMessagesNotVisible) || 0;
              const delayed = Number(attrs.attributes.ApproximateNumberOfMessagesDelayed) || 0;

              totalMessages += available;
              totalInFlight += inFlight;
              totalDelayed += delayed;

              queueStats.push({ name: queueName, available, inFlight, delayed });
            } catch {
              // Skip queues that error
            }
          }

          console.log('=== Message Queue Service Stats ===\n');
          console.log(`Total Queues:        ${totalQueues}`);
          console.log(`DLQ Queues:          ${dlqQueues.length}`);
          console.log(`Queues Created:      ${queuesCreated}`);
          console.log(`Queues Deleted:      ${queuesDeleted}`);
          console.log('');
          console.log(`Messages Sent:       ${messagesSent}`);
          console.log(`Messages Received:   ${messagesReceived}`);
          console.log(`Messages Deleted:    ${messagesDeleted}`);
          console.log(`Messages Available:  ${totalMessages}`);
          console.log(`Messages In-Flight:  ${totalInFlight}`);
          console.log(`Messages Delayed:    ${totalDelayed}`);
          console.log('');

          // Health check
          const healthResponse = (await httpGet('/health')) as { status: string };
          console.log(`Service Status:      ${healthResponse.status}`);

          // Per-queue breakdown (only non-empty queues)
          const nonEmptyQueues = queueStats.filter(q => q.available > 0 || q.inFlight > 0 || q.delayed > 0);
          if (nonEmptyQueues.length > 0) {
            console.log('\n=== Queue Message Counts ===\n');
            console.log('Queue Name'.padEnd(40) + 'Available'.padEnd(12) + 'In-Flight'.padEnd(12) + 'Delayed');
            console.log('-'.repeat(76));
            for (const queue of nonEmptyQueues) {
              const name = queue.name.length > 38 ? queue.name.substring(0, 35) + '...' : queue.name;
              console.log(
                name.padEnd(40) +
                String(queue.available).padEnd(12) +
                String(queue.inFlight).padEnd(12) +
                String(queue.delayed)
              );
            }
          }

          // Warnings
          if (dlqQueues.length > 5) {
            console.log('\n⚠️  Warning: High number of DLQ queues detected');
          }
          if (totalInFlight > 1000) {
            console.log('\n⚠️  Warning: High number of in-flight messages');
          }
          const largeQueues = queueStats.filter(q => q.available > 10000);
          if (largeQueues.length > 0) {
            console.log(`\n⚠️  Warning: ${largeQueues.length} queue(s) with >10,000 messages`);
          }
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  );

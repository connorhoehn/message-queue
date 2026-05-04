// CLI commands for consumer group operations

import { Command } from 'commander';
import { httpGet, httpPost } from '../client.js';

export const consumerGroupsCommand = new Command('consumer-groups')
  .alias('cg')
  .description('Manage consumer groups')
  .addCommand(
    new Command('list')
      .description('List all consumer groups')
      .action(async () => {
        try {
          console.log('Note: Consumer groups are ephemeral and created on join.');
          console.log('Use "describe <group-id>" to see group details.');
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('join')
      .description('Join a consumer group')
      .argument('<group-id>', 'Consumer group ID')
      .argument('<consumer-id>', 'Consumer ID')
      .option('--strategy <strategy>', 'Assignment strategy (range|round-robin)', 'range')
      .action(async (groupId, consumerId, options) => {
        try {
          const response = await httpPost(`/api/v1/consumer-groups/${groupId}/join`, {
            consumer_id: consumerId,
            strategy: options.strategy,
          });
          console.log('Joined group:', JSON.stringify(response, null, 2));
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('leave')
      .description('Leave a consumer group')
      .argument('<group-id>', 'Consumer group ID')
      .argument('<consumer-id>', 'Consumer ID')
      .action(async (groupId, consumerId) => {
        try {
          await httpPost(`/api/v1/consumer-groups/${groupId}/leave`, {
            consumer_id: consumerId,
          });
          console.log('Left group');
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('describe')
      .description('Get consumer group info')
      .argument('<group-id>', 'Consumer group ID')
      .action(async (groupId) => {
        try {
          const response = await httpGet(`/api/v1/consumer-groups/${groupId}`);
          console.log('Consumer group info:', JSON.stringify(response, null, 2));
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('offsets')
      .description('Get consumer group offsets')
      .argument('<group-id>', 'Consumer group ID')
      .action(async (groupId) => {
        try {
          const response = await httpGet(`/api/v1/consumer-groups/${groupId}/offsets`);
          console.log('Offsets:', JSON.stringify(response, null, 2));
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('commit')
      .description('Commit an offset for a partition')
      .argument('<group-id>', 'Consumer group ID')
      .argument('<partition>', 'Partition number')
      .argument('<offset>', 'Offset to commit')
      .action(async (groupId, partition, offset) => {
        try {
          await httpPost(`/api/v1/consumer-groups/${groupId}/offsets`, {
            partition: parseInt(partition, 10),
            offset: parseInt(offset, 10),
          });
          console.log('Offset committed');
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  );

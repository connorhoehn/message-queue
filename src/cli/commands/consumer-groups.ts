// CLI commands for consumer group operations

import { Command } from 'commander';
import { httpGet, httpPost } from '../client.js';

export interface JoinGroupOpts {
  strategy: string;
}

export interface JoinGroupPayload {
  consumer_id: string;
  strategy: string;
}

export interface LeaveGroupPayload {
  consumer_id: string;
}

export interface CommitOffsetPayload {
  partition: number;
  offset: number;
}

export function buildJoinPath(groupId: string): string {
  return `/api/v1/consumer-groups/${groupId}/join`;
}

export function buildJoinPayload(consumerId: string, opts: JoinGroupOpts): JoinGroupPayload {
  return { consumer_id: consumerId, strategy: opts.strategy };
}

export function buildLeavePath(groupId: string): string {
  return `/api/v1/consumer-groups/${groupId}/leave`;
}

export function buildLeavePayload(consumerId: string): LeaveGroupPayload {
  return { consumer_id: consumerId };
}

export function buildDescribePath(groupId: string): string {
  return `/api/v1/consumer-groups/${groupId}`;
}

export function buildOffsetsPath(groupId: string): string {
  return `/api/v1/consumer-groups/${groupId}/offsets`;
}

export function buildCommitOffsetPayload(partition: string, offset: string): CommitOffsetPayload {
  return {
    partition: parseInt(partition, 10),
    offset: parseInt(offset, 10),
  };
}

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
          const response = await httpPost(
            buildJoinPath(groupId),
            buildJoinPayload(consumerId, options),
          );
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
          await httpPost(buildLeavePath(groupId), buildLeavePayload(consumerId));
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
          const response = await httpGet(buildDescribePath(groupId));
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
          const response = await httpGet(buildOffsetsPath(groupId));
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
          await httpPost(
            buildOffsetsPath(groupId),
            buildCommitOffsetPayload(partition, offset),
          );
          console.log('Offset committed');
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  );

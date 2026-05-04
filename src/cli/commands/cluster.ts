// CLI commands for cluster operations

import { Command } from 'commander';
import { httpGet } from '../client.js';

export const clusterCommand = new Command('cluster')
  .description('Cluster management and status')
  .addCommand(
    new Command('status')
      .description('Show cluster status and topology')
      .action(async () => {
        try {
          const response = (await httpGet('/api/v1/cluster/status')) as {
            node_id: string;
            role: string;
            term: number;
            peers: Array<{ id: string; address: string; state: string }>;
            shard_assignments: string[];
            uptime_seconds: number;
          };

          console.log('Cluster Status');
          console.log('==============');
          console.log(`Node ID:       ${response.node_id}`);
          console.log(`Role:          ${response.role}`);
          console.log(`Term:          ${response.term}`);
          console.log(`Uptime:        ${response.uptime_seconds}s`);
          console.log(`Peers:         ${response.peers.length}`);
          console.log(`Shards:        ${response.shard_assignments.length}`);

          if (response.peers.length > 0) {
            console.log('\nPeer Nodes:');
            console.log('ID                    Role        Address           State');
            console.log('------------------------------------------------------------');
            for (const peer of response.peers) {
              console.log(
                `${peer.id.padEnd(20)} ${peer.state.padEnd(11)} ${(peer.address || '-').padEnd(17)} ${peer.state}`
              );
            }
          }

          if (response.shard_assignments.length > 0) {
            console.log('\nShard Assignments:');
            for (const shard of response.shard_assignments) {
              console.log(`  - ${shard}`);
            }
          }
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('nodes')
      .description('List all cluster nodes')
      .action(async () => {
        try {
          const response = (await httpGet('/api/v1/cluster/status')) as {
            node_id: string;
            role: string;
            peers: Array<{ id: string; address: string; state: string }>;
          };

          console.log('Cluster Nodes');
          console.log('=============');
          console.log(`Current: ${response.node_id} (${response.role})`);

          if (response.peers.length > 0) {
            console.log('\nPeers:');
            for (const peer of response.peers) {
              console.log(`  - ${peer.id} (${peer.state}) @ ${peer.address || 'unknown'}`);
            }
          } else {
            console.log('\nNo peer nodes (standalone mode)');
          }
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  )
  .addCommand(
    new Command('shards')
      .description('Show shard-to-node mapping')
      .action(async () => {
        try {
          const response = (await httpGet('/api/v1/cluster/status')) as {
            node_id: string;
            shard_assignments: string[];
          };

          console.log('Shard Assignments');
          console.log('=================');
          console.log(`Node: ${response.node_id}`);

          if (response.shard_assignments.length > 0) {
            console.log('\nShards:');
            for (const shard of response.shard_assignments) {
              console.log(`  - ${shard}`);
            }
          } else {
            console.log('\nNo shards assigned (standalone mode or not ready)');
          }
        } catch (err) {
          console.error('Error:', err instanceof Error ? err.message : err);
          process.exit(1);
        }
      })
  );

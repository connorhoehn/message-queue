#!/usr/bin/env node
// CLI entry point

import { Command } from 'commander';
import { queuesCommand } from './commands/queues.js';
import { messagesCommand } from './commands/messages.js';
import { consumerGroupsCommand } from './commands/consumer-groups.js';
import { dlqCommand } from './commands/dlq.js';
import { adminCommand } from './commands/admin.js';
import { quotasCommand } from './commands/quotas.js';
import { replicationCommand } from './commands/replication.js';
import { storageCommand } from './commands/storage.js';

const program = new Command();

program
  .name('message-queue')
  .description('CLI for message queue operations')
  .version('0.1.0');

program.addCommand(queuesCommand);
program.addCommand(messagesCommand);
program.addCommand(consumerGroupsCommand);
program.addCommand(dlqCommand);
program.addCommand(adminCommand);
program.addCommand(quotasCommand);
program.addCommand(replicationCommand);
program.addCommand(storageCommand);

program.parse();

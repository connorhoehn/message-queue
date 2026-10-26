import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, symlinkSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const repo = fileURLToPath(new URL('..', import.meta.url));
const temporary = mkdtempSync(join(tmpdir(), 'mq-client-package-'));
try {
  const pack = JSON.parse(execFileSync('npm', ['pack', '--ignore-scripts', '--json', '--pack-destination', temporary], { cwd: repo, encoding: 'utf8' }));
  assert.equal(pack.length, 1);
  const target = join(temporary, 'node_modules/@connorhoehnslalom/message-queue');
  mkdirSync(target, { recursive: true });
  execFileSync('tar', ['-xzf', join(temporary, pack[0].filename), '--strip-components=1', '-C', target]);
  // Resolve the pinned signing dependency while testing the actual packed MQ files.
  symlinkSync(join(repo, 'node_modules'), join(target, 'node_modules'), 'dir');
  writeFileSync(join(temporary, 'verify.mjs'), `
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { HttpMessageQueue, MessageQueueError } from '@connorhoehnslalom/message-queue/client';
import * as types from '@connorhoehnslalom/message-queue/types';
const require = createRequire(import.meta.url);
const cjs = require('@connorhoehnslalom/message-queue/client');
assert.equal(cjs.HttpMessageQueue, HttpMessageQueue);
assert.equal(cjs.MessageQueueError, MessageQueueError);
assert.equal(Object.keys(types).filter(k => k !== 'default' && k !== '__esModule' && k !== 'module.exports').length, 0);
const loaded = Object.keys(require.cache);
assert.equal(loaded.some(p => /distributed-core|@aws-sdk|pino|express|jsonwebtoken|jwks-rsa|dist[\\\\/]server/.test(p)), false, loaded.join('\\n'));
const client = new HttpMessageQueue({ baseUrl: 'http://localhost', serviceId: 'packed-client', secret: 'fixture-only',
  fetchImpl: async () => new Response(JSON.stringify({ message_id: 'packed' })) });
assert.deepEqual(await client.send('q', 'body'), { message_id: 'packed' });
console.log('Packed import/require identity and isolated client/types runtime passed on ' + process.version);
`);
  execFileSync(process.execPath, [join(temporary, 'verify.mjs')], { stdio: 'inherit', timeout: 15_000 });
  writeFileSync(join(temporary, 'browser.ts'), `
import type { MessageQueue, SubscriptionMessageQueue, SubscriptionHandle, SubscriptionMember, SubscriptionHistoryPage, QueueConfiguration, QueueMessage } from '@connorhoehnslalom/message-queue/types';
import * as emptyRuntime from '@connorhoehnslalom/message-queue/types';
const configuration: Partial<QueueConfiguration> = { fifo_queue: true };
export function consume(queue: MessageQueue, message: QueueMessage) {
  return queue.extend('jobs', message.receipt_handle, 60);
}
export async function subscribe(queue: SubscriptionMessageQueue, subscription: SubscriptionHandle, member: SubscriptionMember): Promise<SubscriptionHistoryPage> {
  await queue.receive('jobs', { subscription });
  await queue.commitSubscriptionOffset('jobs', subscription, member, 1);
  return queue.inventorySubscriptionHistory('jobs');
}
export { configuration, emptyRuntime };
`);
  writeFileSync(join(temporary, 'tsconfig.json'), JSON.stringify({ compilerOptions: {
    target: 'ES2022', module: 'ESNext', moduleResolution: 'Bundler', lib: ['ES2022', 'DOM'],
    strict: true, noEmit: true, types: [], skipLibCheck: false,
  }, files: ['browser.ts'] }));
  execFileSync(process.execPath, [resolve(repo, 'node_modules/typescript/bin/tsc'), '-p', join(temporary, 'tsconfig.json')], { stdio: 'inherit' });
  console.log('Packed browser types compile with no Node types');
} finally {
  rmSync(temporary, { recursive: true, force: true });
}

# @connorhoehn/message-queue

A message queue with SQS-style semantics: standard and FIFO queues, visibility
timeouts, delays, dead-letter queues, consumer groups and durable subscriptions.
Run it as an HTTP and WebSocket service, or use it inside a Node process as a
library. Messages live in memory by default, or in a DynamoDB-compatible table
when they must survive a restart. It is for people who want SQS behaviour they
can run themselves; it does not speak the SQS wire protocol, so AWS SDK clients
cannot talk to it.

## Paste this into Claude or Codex

```text
Install and try https://github.com/connorhoehn/message-queue for me.

1. Check that `node --version` is 20 or later and git is installed. No GitHub
   account, SSH key or token is needed.
2. Decide which I need. If my project only needs the library or the HTTP client,
   run `npm install github:connorhoehn/message-queue` in my project (it builds
   itself, which takes a few minutes) and skip to step 5.
3. To run the service: git clone https://github.com/connorhoehn/message-queue.git
   && cd message-queue && npm ci
4. Start it with `SCHEMA_VALIDATION_ENABLED=false npm run dev` (port 3000; set
   PORT if that is taken). Check that GET /health answers 200, then create a
   queue, send a message and receive it with the curl commands in README.md.
5. For the library: run the TypeScript example in README.md and check that it
   prints "hello".
6. Report what you installed, the commands you ran and their output, and
   anything that failed. Say that storage is in memory and that `npm run dev`
   has authentication switched off.

Don't deploy anything or create cloud resources.
```

## By hand

```bash
git clone https://github.com/connorhoehn/message-queue.git
cd message-queue
npm ci
SCHEMA_VALIDATION_ENABLED=false npm run dev   # http://localhost:3000
```

`docker compose up --build` runs the same service in a container.

## Example

Over HTTP:

```bash
curl -X POST localhost:3000/api/v1/queues -H 'Content-Type: application/json' \
  -d '{"queue_name": "demo", "configuration": {}}'
curl -X POST localhost:3000/api/v1/queues/demo/messages -H 'Content-Type: application/json' \
  -d '{"message_body": "hello"}'
curl localhost:3000/api/v1/queues/demo/messages
```

As a library:

```ts
import { QueueService } from '@connorhoehn/message-queue';

const queues = new QueueService();
await queues.createQueue({ queue_name: 'demo', configuration: {} });
await queues.sendMessage({ queue_name: 'demo', message_body: 'hello' });
const { messages } = await queues.receiveMessage({ queue_name: 'demo' });
console.log(messages[0].body);
await queues.deleteMessage({ queue_name: 'demo', receipt_handle: messages[0].receipt_handle });
await queues.shutdown();
```

`HttpMessageQueue` from `@connorhoehn/message-queue/client` is the client for a
running service. Outside `npm run dev` the service refuses requests until you set
its secrets; [docs/configuration.md](docs/configuration.md) covers those and the
durable stores. It works with
[event-catalog](https://github.com/connorhoehn/event-catalog), which publishes
durable events through it.

## License

MIT

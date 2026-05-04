// Integration test: webhook notifications for queue events

import { QueueService } from '../../src/services/QueueService.js';
import { webhookManager } from '../../src/services/WebhookManager.js';
import { consumerGroupManager } from '../../src/services/ConsumerGroupManager.js';
import http from 'http';

describe('Webhook notifications integration', () => {
  let queueService: QueueService;
  let webhookServer: http.Server;
  let receivedPayloads: any[] = [];
  const webhookPort = 9876;
  const webhookUrl = `http://localhost:${webhookPort}/webhook`;

  beforeAll((done) => {
    queueService = new QueueService();

    // Start a simple webhook receiver server
    webhookServer = http.createServer((req, res) => {
      if (req.method === 'POST' && req.url === '/webhook') {
        let body = '';
        req.on('data', (chunk) => {
          body += chunk.toString();
        });
        req.on('end', () => {
          receivedPayloads.push(JSON.parse(body));
          res.writeHead(200);
          res.end('OK');
        });
      } else {
        res.writeHead(404);
        res.end();
      }
    });

    webhookServer.listen(webhookPort, done);
  });

  afterAll((done) => {
    webhookServer.close(done);
    webhookManager.shutdown();
  });

  beforeEach(() => {
    receivedPayloads = [];
    webhookManager.clearAll();
  });

  afterEach(async () => {
    const queues = ['webhook-test-queue', 'webhook-test-queue-dlq'];
    for (const queue of queues) {
      try {
        await queueService.deleteQueue({ queue_name: queue });
      } catch {
        // Ignore
      }
    }
  });

  it('should trigger webhook on queue_depth_exceeded event', async () => {
    const queueName = 'webhook-test-queue';

    await queueService.createQueue({ queue_name: queueName });

    queueService.createWebhook(queueName, webhookUrl, ['queue_depth_exceeded'], {
      queueDepthThreshold: 2,
    });

    await queueService.sendMessage({ queue_name: queueName, message_body: 'msg1' });
    await queueService.sendMessage({ queue_name: queueName, message_body: 'msg2' });
    await queueService.sendMessage({ queue_name: queueName, message_body: 'msg3' });

    await new Promise((resolve) => setTimeout(resolve, 500));

    const payload = receivedPayloads.find((p) => p.event === 'queue_depth_exceeded');
    expect(payload).toBeDefined();
    expect(payload.queue_name).toBe(queueName);
    expect(payload.data.queue_depth).toBeGreaterThanOrEqual(2);
  }, 5000);

  it('should create and list webhooks', async () => {
    const queueName = 'webhook-test-queue';
    await queueService.createQueue({ queue_name: queueName });

    const webhook1 = queueService.createWebhook(queueName, webhookUrl, ['dlq_threshold_exceeded']);
    const webhook2 = queueService.createWebhook(queueName, webhookUrl, ['queue_depth_exceeded']);

    const webhooks = queueService.getWebhooks(queueName);

    expect(webhooks).toHaveLength(2);
    expect(webhooks.map((w) => w.id)).toContain(webhook1);
    expect(webhooks.map((w) => w.id)).toContain(webhook2);
  });

  it('should delete a webhook', async () => {
    const queueName = 'webhook-test-queue';
    await queueService.createQueue({ queue_name: queueName });

    const webhookId = queueService.createWebhook(queueName, webhookUrl, ['dlq_threshold_exceeded']);

    const before = queueService.getWebhooks(queueName);
    expect(before).toHaveLength(1);

    const deleted = queueService.deleteWebhook(queueName, webhookId);
    expect(deleted).toBe(true);

    const after = queueService.getWebhooks(queueName);
    expect(after).toHaveLength(0);
  });

  it('should retry webhook delivery on failure', async () => {
    const queueName = 'webhook-test-queue';
    await queueService.createQueue({ queue_name: queueName });

    queueService.createWebhook(queueName, 'http://localhost:9999/invalid', ['queue_depth_exceeded'], {
      queueDepthThreshold: 1,
    });

    await queueService.sendMessage({ queue_name: queueName, message_body: 'test' });

    await new Promise((resolve) => setTimeout(resolve, 500));

    const retryQueueSize = webhookManager.getRetryQueueSize();
    expect(retryQueueSize).toBeGreaterThanOrEqual(1);
  }, 5000);

  it('should trigger webhook on consumer_group_rebalanced event', async () => {
    const groupId = 'webhook-test-group';

    queueService.createWebhook(groupId, webhookUrl, ['consumer_group_rebalanced']);

    await consumerGroupManager.joinGroup(groupId, 'consumer-1');

    await new Promise((resolve) => setTimeout(resolve, 500));

    const payload = receivedPayloads.find((p) => p.event === 'consumer_group_rebalanced');
    expect(payload).toBeDefined();
    expect(payload.queue_name).toBe(groupId);

    await consumerGroupManager.leaveGroup(groupId, 'consumer-1');
  }, 5000);
});

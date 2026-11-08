// Integration test to verify event-driven push has lower latency than polling

import WebSocket from 'ws';
import { QueueService } from '../../src/services/QueueService.js';
import { WebSocketService } from '../../src/services/WebSocketService.js';
import http from 'http';

describe('WebSocket Event-Driven Push', () => {
  let server: http.Server;
  let queueService: QueueService;
  let wsService: WebSocketService;
  let wsClient: WebSocket;

  beforeEach(() => {
    queueService = new QueueService();
    server = http.createServer();
    wsService = new WebSocketService(server, queueService, { insecure: true });
    server.listen(0); // Random port
  });

  afterEach(() => {
    if (wsClient && wsClient.readyState === WebSocket.OPEN) {
      wsClient.close();
    }
    wsService.close();
    server.close();
  });

  it('should deliver messages with near-zero latency using event-driven push', async () => {
    // Create queue
    await queueService.createQueue({
      queue_name: 'latency-test-queue',
      configuration: { fifo_queue: false },
    });

    // Connect WebSocket client
    const port = (server.address() as any).port;
    wsClient = new WebSocket(`ws://localhost:${port}/ws`);

    await new Promise<void>((resolve) => {
      wsClient.on('open', () => resolve());
    });

    // Subscribe
    wsClient.send(
      JSON.stringify({
        type: 'subscribe',
        queueName: 'latency-test-queue',
        acknowledgmentEnabled: false,
      })
    );

    // Wait for subscription confirmation
    await new Promise<void>((resolve) => {
      wsClient.on('message', (data) => {
        const msg = JSON.parse(data.toString());
        if (msg.type === 'subscribed') {
          resolve();
        }
      });
    });

    // Measure latency: send message and track time to WebSocket delivery
    const sendTimestamp = Date.now();

    await queueService.sendMessage({
      queue_name: 'latency-test-queue',
      message_body: 'latency-test-message',
    });

    const receiveLatency = await new Promise<number>((resolve) => {
      wsClient.on('message', (data) => {
        const msg = JSON.parse(data.toString());
        if (msg.type === 'message') {
          const latency = Date.now() - sendTimestamp;
          resolve(latency);
        }
      });
    });

    // Event-driven push should deliver in well under 100ms
    // Polling mode would have up to 1000ms latency
    expect(receiveLatency).toBeLessThan(100);
    console.log(`Event-driven push latency: ${receiveLatency}ms`);
  }, 10000);

  it('should handle multiple rapid sends with event-driven push', async () => {
    await queueService.createQueue({
      queue_name: 'rapid-test-queue',
      configuration: { fifo_queue: false },
    });

    const port = (server.address() as any).port;
    wsClient = new WebSocket(`ws://localhost:${port}/ws`);

    await new Promise<void>((resolve) => {
      wsClient.on('open', () => resolve());
    });

    wsClient.send(
      JSON.stringify({
        type: 'subscribe',
        queueName: 'rapid-test-queue',
        acknowledgmentEnabled: false,
      })
    );

    await new Promise<void>((resolve) => {
      wsClient.on('message', (data) => {
        const msg = JSON.parse(data.toString());
        if (msg.type === 'subscribed') {
          resolve();
        }
      });
    });

    const receivedMessages: string[] = [];
    const messagePromise = new Promise<void>((resolve) => {
      wsClient.on('message', (data) => {
        const msg = JSON.parse(data.toString());
        if (msg.type === 'message') {
          receivedMessages.push(msg.message.body);
          if (receivedMessages.length === 5) {
            resolve();
          }
        }
      });
    });

    // Send 5 messages rapidly
    for (let i = 0; i < 5; i++) {
      await queueService.sendMessage({
        queue_name: 'rapid-test-queue',
        message_body: `message-${i}`,
      });
    }

    await messagePromise;

    expect(receivedMessages).toHaveLength(5);
    expect(receivedMessages).toEqual(['message-0', 'message-1', 'message-2', 'message-3', 'message-4']);
  }, 10000);
});

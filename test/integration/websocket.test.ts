// Integration tests for WebSocket real-time message push

import WebSocket from 'ws';
import { QueueService } from '../../src/services/QueueService.js';
import { WebSocketService } from '../../src/services/WebSocketService.js';
import { createApp } from '../../src/server/app.js';
import type { Server } from 'http';

describe('WebSocket Integration Tests', () => {
  let queueService: QueueService;
  let wsService: WebSocketService;
  let server: Server;
  let baseUrl: string;
  let wsUrl: string;

  beforeAll(async () => {
    queueService = new QueueService();
    const app = createApp(queueService, { insecure: true });

    await new Promise<void>((resolve) => {
      server = app.listen(0, () => {
        const addr = server.address();
        if (addr && typeof addr !== 'string') {
          baseUrl = `http://localhost:${addr.port}`;
          wsUrl = `ws://localhost:${addr.port}/ws`;
        }
        resolve();
      });
    });

    wsService = new WebSocketService(server, queueService, { insecure: true });
  });

  afterAll((done) => {
    wsService.close();
    server.close(done);
  });

  beforeEach(async () => {
    // Clean up queues - skip for now as listQueues returns different format
    // Tests will create uniquely named queues
  });

  it('should establish WebSocket connection and receive welcome message', (done) => {
    const ws = new WebSocket(wsUrl);

    ws.on('message', (data) => {
      const message = JSON.parse(data.toString());
      expect(message.type).toBe('connected');
      expect(message.clientId).toBeDefined();
      ws.close();
    });

    ws.on('close', () => {
      done();
    });

    ws.on('error', (error) => {
      done(error);
    });
  });

  it('should subscribe to a queue and receive messages in real-time', (done) => {
    const queueName = 'test-websocket-queue';
    let messageReceived = false;

    // Create queue
    queueService
      .createQueue({ queue_name: queueName })
      .then(() => {
        const ws = new WebSocket(wsUrl);

        ws.on('message', (data) => {
          const message = JSON.parse(data.toString());

          if (message.type === 'connected') {
            // Subscribe to queue
            ws.send(
              JSON.stringify({
                type: 'subscribe',
                queueName,
                acknowledgmentEnabled: false,
              })
            );
          } else if (message.type === 'subscribed') {
            expect(message.queueName).toBe(queueName);

            // Send a message to the queue
            queueService.sendMessage({
              queue_name: queueName,
              message_body: 'Hello WebSocket!',
            });
          } else if (message.type === 'message') {
            expect(message.queueName).toBe(queueName);
            expect(message.message.body).toBe('Hello WebSocket!');
            messageReceived = true;
            ws.close();
          }
        });

        ws.on('close', () => {
          expect(messageReceived).toBe(true);
          done();
        });

        ws.on('error', (error) => {
          done(error);
        });
      })
      .catch(done);
  }, 10000);

  it('should support acknowledgment protocol', (done) => {
    const queueName = 'test-ack-queue';
    let messageId: string;
    let receiptHandle: string;

    // Create queue
    queueService
      .createQueue({ queue_name: queueName })
      .then(() => {
        const ws = new WebSocket(wsUrl);

        ws.on('message', (data) => {
          const message = JSON.parse(data.toString());

          if (message.type === 'connected') {
            // Subscribe with acknowledgment enabled
            ws.send(
              JSON.stringify({
                type: 'subscribe',
                queueName,
                acknowledgmentEnabled: true,
              })
            );
          } else if (message.type === 'subscribed') {
            expect(message.acknowledgmentEnabled).toBe(true);

            // Send a message
            queueService.sendMessage({
              queue_name: queueName,
              message_body: 'Ack test message',
            });
          } else if (message.type === 'message') {
            expect(message.acknowledgmentRequired).toBe(true);
            messageId = message.message.message_id;
            receiptHandle = message.message.receipt_handle;

            // Send acknowledgment
            ws.send(
              JSON.stringify({
                type: 'ack',
                messageId,
                receiptHandle,
              })
            );
          } else if (message.type === 'ack-confirmed') {
            expect(message.messageId).toBe(messageId);
            ws.close();
          }
        });

        ws.on('close', () => {
          done();
        });

        ws.on('error', (error) => {
          done(error);
        });
      })
      .catch(done);
  }, 10000);

  it('should handle unsubscribe', (done) => {
    const queueName = 'test-unsubscribe-queue';

    // Create queue
    queueService
      .createQueue({ queue_name: queueName })
      .then(() => {
        const ws = new WebSocket(wsUrl);

        ws.on('message', (data) => {
          const message = JSON.parse(data.toString());

          if (message.type === 'connected') {
            ws.send(
              JSON.stringify({
                type: 'subscribe',
                queueName,
              })
            );
          } else if (message.type === 'subscribed') {
            // Unsubscribe
            ws.send(
              JSON.stringify({
                type: 'unsubscribe',
                queueName,
              })
            );
          } else if (message.type === 'unsubscribed') {
            expect(message.queueName).toBe(queueName);
            ws.close();
          }
        });

        ws.on('close', () => {
          done();
        });

        ws.on('error', (error) => {
          done(error);
        });
      })
      .catch(done);
  }, 10000);

  it('should respond to ping with pong', (done) => {
    const ws = new WebSocket(wsUrl);

    ws.on('message', (data) => {
      const message = JSON.parse(data.toString());

      if (message.type === 'connected') {
        ws.send(JSON.stringify({ type: 'ping' }));
      } else if (message.type === 'pong') {
        expect(message.timestamp).toBeDefined();
        ws.close();
      }
    });

    ws.on('close', () => {
      done();
    });

    ws.on('error', (error) => {
      done(error);
    });
  });

  it('should distribute messages round-robin to multiple subscribers', (done) => {
    const queueName = 'test-roundrobin-queue';
    const ws1ReceivedMessages: string[] = [];
    const ws2ReceivedMessages: string[] = [];
    let ws1: WebSocket;
    let ws2: WebSocket;
    let subscribedCount = 0;

    // Create queue
    queueService
      .createQueue({ queue_name: queueName })
      .then(() => {
        ws1 = new WebSocket(wsUrl);
        ws2 = new WebSocket(wsUrl);

        const handleWs1Message = (data: any) => {
          const message = JSON.parse(data.toString());

          if (message.type === 'connected') {
            ws1.send(
              JSON.stringify({
                type: 'subscribe',
                queueName,
              })
            );
          } else if (message.type === 'subscribed') {
            subscribedCount++;
            if (subscribedCount === 2) {
              // Both subscribed, send 4 messages
              Promise.all([
                queueService.sendMessage({ queue_name: queueName, message_body: 'Message 1' }),
                queueService.sendMessage({ queue_name: queueName, message_body: 'Message 2' }),
                queueService.sendMessage({ queue_name: queueName, message_body: 'Message 3' }),
                queueService.sendMessage({ queue_name: queueName, message_body: 'Message 4' }),
              ]);
            }
          } else if (message.type === 'message') {
            ws1ReceivedMessages.push(message.message.body);
            checkComplete();
          }
        };

        const handleWs2Message = (data: any) => {
          const message = JSON.parse(data.toString());

          if (message.type === 'connected') {
            ws2.send(
              JSON.stringify({
                type: 'subscribe',
                queueName,
              })
            );
          } else if (message.type === 'subscribed') {
            subscribedCount++;
            if (subscribedCount === 2) {
              Promise.all([
                queueService.sendMessage({ queue_name: queueName, message_body: 'Message 1' }),
                queueService.sendMessage({ queue_name: queueName, message_body: 'Message 2' }),
                queueService.sendMessage({ queue_name: queueName, message_body: 'Message 3' }),
                queueService.sendMessage({ queue_name: queueName, message_body: 'Message 4' }),
              ]);
            }
          } else if (message.type === 'message') {
            ws2ReceivedMessages.push(message.message.body);
            checkComplete();
          }
        };

        const checkComplete = () => {
          if (ws1ReceivedMessages.length + ws2ReceivedMessages.length >= 4) {
            // Each subscriber should have received some messages
            expect(ws1ReceivedMessages.length).toBeGreaterThan(0);
            expect(ws2ReceivedMessages.length).toBeGreaterThan(0);
            expect(ws1ReceivedMessages.length + ws2ReceivedMessages.length).toBe(4);

            ws1.close();
            ws2.close();
            done();
          }
        };

        ws1.on('message', handleWs1Message);
        ws2.on('message', handleWs2Message);

        ws1.on('error', done);
        ws2.on('error', done);
      })
      .catch(done);
  }, 15000);
});

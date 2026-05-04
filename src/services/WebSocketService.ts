// WebSocket service for real-time message push

import { WebSocket, WebSocketServer } from 'ws';
import type { Server } from 'http';
import { v4 as uuidv4 } from 'uuid';
import logger from '../logger.js';
import type { QueueService } from './QueueService.js';
import type { Message } from '../types/index.js';

interface QueueSubscription {
  queueName: string;
  clientId: string;
  ws: WebSocket;
  acknowledgmentEnabled: boolean;
  pendingAcks: Set<string>; // Message IDs awaiting acknowledgment
  eventListener?: () => void; // Event listener for message-available events
}

export class WebSocketService {
  private wss: WebSocketServer;
  private subscriptions: Map<string, QueueSubscription[]> = new Map(); // queueName -> subscribers
  private clientSubscriptions: Map<WebSocket, QueueSubscription> = new Map(); // ws -> subscription
  private queueService: QueueService;
  private messagePollers: Map<string, NodeJS.Timeout> = new Map(); // queueName -> interval (fallback)
  private eventDrivenQueues: Set<string> = new Set(); // Queues using event-driven push

  constructor(server: Server, queueService: QueueService) {
    this.queueService = queueService;
    this.wss = new WebSocketServer({
      server,
      path: '/ws'
    });

    this.wss.on('connection', (ws, req) => {
      this.handleConnection(ws, req);
    });

    logger.info('WebSocket server initialized');
  }

  private handleConnection(ws: WebSocket, req: any) {
    const clientId = uuidv4();
    logger.info({ clientId, url: req.url }, 'WebSocket client connected');

    ws.on('message', (data) => {
      this.handleMessage(ws, clientId, data);
    });

    ws.on('close', () => {
      this.handleDisconnect(ws, clientId);
    });

    ws.on('error', (error) => {
      logger.error({ clientId, error }, 'WebSocket error');
    });

    // Send welcome message
    this.sendToClient(ws, {
      type: 'connected',
      clientId,
      timestamp: new Date().toISOString(),
    });
  }

  private handleMessage(ws: WebSocket, clientId: string, data: any) {
    try {
      const message = JSON.parse(data.toString());

      switch (message.type) {
        case 'subscribe':
          this.handleSubscribe(ws, clientId, message);
          break;
        case 'unsubscribe':
          this.handleUnsubscribe(ws, clientId, message);
          break;
        case 'ack':
          this.handleAck(ws, clientId, message);
          break;
        case 'ping':
          this.sendToClient(ws, { type: 'pong', timestamp: new Date().toISOString() });
          break;
        default:
          this.sendToClient(ws, { type: 'error', message: `Unknown message type: ${message.type}` });
      }
    } catch (error) {
      logger.error({ clientId, error }, 'Failed to parse WebSocket message');
      this.sendToClient(ws, { type: 'error', message: 'Invalid message format' });
    }
  }

  private handleSubscribe(ws: WebSocket, clientId: string, message: any) {
    const { queueName, acknowledgmentEnabled = false } = message;

    if (!queueName) {
      this.sendToClient(ws, { type: 'error', message: 'Missing queueName' });
      return;
    }

    // Check if queue exists
    try {
      // Create subscription
      const subscription: QueueSubscription = {
        queueName,
        clientId,
        ws,
        acknowledgmentEnabled,
        pendingAcks: new Set(),
      };

      // Store subscription
      if (!this.subscriptions.has(queueName)) {
        this.subscriptions.set(queueName, []);
      }
      this.subscriptions.get(queueName)!.push(subscription);
      this.clientSubscriptions.set(ws, subscription);

      // Try event-driven push first, fall back to polling
      if (!this.eventDrivenQueues.has(queueName) && !this.messagePollers.has(queueName)) {
        const success = this.startEventDrivenPush(queueName);
        if (!success) {
          // Fall back to polling if event subscription fails
          this.startQueuePoller(queueName);
        }
      }

      logger.info({ clientId, queueName, acknowledgmentEnabled }, 'Client subscribed to queue');

      this.sendToClient(ws, {
        type: 'subscribed',
        queueName,
        acknowledgmentEnabled,
        timestamp: new Date().toISOString(),
      });
    } catch (error: any) {
      logger.error({ clientId, queueName, error }, 'Failed to subscribe');
      this.sendToClient(ws, { type: 'error', message: error.message });
    }
  }

  private handleUnsubscribe(ws: WebSocket, clientId: string, message: any) {
    const { queueName } = message;

    if (!queueName) {
      this.sendToClient(ws, { type: 'error', message: 'Missing queueName' });
      return;
    }

    const subscribers = this.subscriptions.get(queueName);
    if (subscribers) {
      const index = subscribers.findIndex((sub) => sub.ws === ws);
      if (index !== -1) {
        subscribers.splice(index, 1);

        // Stop polling if no more subscribers
        if (subscribers.length === 0) {
          this.stopQueuePoller(queueName);
          this.subscriptions.delete(queueName);
        }
      }
    }

    this.clientSubscriptions.delete(ws);

    logger.info({ clientId, queueName }, 'Client unsubscribed from queue');

    this.sendToClient(ws, {
      type: 'unsubscribed',
      queueName,
      timestamp: new Date().toISOString(),
    });
  }

  private handleAck(ws: WebSocket, clientId: string, message: any) {
    const { messageId, receiptHandle } = message;

    if (!messageId || !receiptHandle) {
      this.sendToClient(ws, { type: 'error', message: 'Missing messageId or receiptHandle' });
      return;
    }

    const subscription = this.clientSubscriptions.get(ws);
    if (!subscription) {
      this.sendToClient(ws, { type: 'error', message: 'No active subscription' });
      return;
    }

    // Remove from pending acks
    subscription.pendingAcks.delete(messageId);

    // Delete the message from the queue
    this.queueService
      .deleteMessage({
        queue_name: subscription.queueName,
        receipt_handle: receiptHandle,
      })
      .then(() => {
        logger.info({ clientId, queueName: subscription.queueName, messageId }, 'Message acknowledged and deleted');
        this.sendToClient(ws, {
          type: 'ack-confirmed',
          messageId,
          timestamp: new Date().toISOString(),
        });
      })
      .catch((error) => {
        logger.error({ clientId, queueName: subscription.queueName, messageId, error }, 'Failed to delete acknowledged message');
        this.sendToClient(ws, { type: 'error', message: 'Failed to acknowledge message' });
      });
  }

  private handleDisconnect(ws: WebSocket, clientId: string) {
    const subscription = this.clientSubscriptions.get(ws);

    if (subscription) {
      const { queueName } = subscription;
      const subscribers = this.subscriptions.get(queueName);

      if (subscribers) {
        const index = subscribers.findIndex((sub) => sub.ws === ws);
        if (index !== -1) {
          const subscription = subscribers[index];

          // Remove event listener if present
          if (subscription.eventListener) {
            const queueInstance = this.queueService.getQueue(queueName);
            if (queueInstance) {
              (queueInstance as any).messageAvailableEmitter?.removeListener('message-available', subscription.eventListener);
            }
          }

          subscribers.splice(index, 1);

          // Stop polling/events if no more subscribers
          if (subscribers.length === 0) {
            this.stopQueuePoller(queueName);
            this.stopEventDrivenPush(queueName);
            this.subscriptions.delete(queueName);
          }
        }
      }

      this.clientSubscriptions.delete(ws);
      logger.info({ clientId, queueName }, 'Client disconnected');
    } else {
      logger.info({ clientId }, 'Client disconnected (no subscription)');
    }
  }

  private startEventDrivenPush(queueName: string): boolean {
    try {
      const queueInstance = this.queueService.getQueue(queueName);
      if (!queueInstance) {
        logger.warn({ queueName }, 'Queue not found, cannot setup event-driven push');
        return false;
      }

      const emitter = (queueInstance as any).messageAvailableEmitter;
      if (!emitter || typeof emitter.on !== 'function') {
        logger.warn({ queueName }, 'Queue does not support message-available events, falling back to polling');
        return false;
      }

      // Subscribe to message-available events
      const eventHandler = () => {
        // Immediately poll when notified of new messages
        this.pollQueue(queueName).catch((error) => {
          logger.error({ queueName, error }, 'Failed to poll queue on message-available event');
        });
      };

      emitter.on('message-available', eventHandler);
      this.eventDrivenQueues.add(queueName);

      // Store event handler reference for cleanup
      const subscribers = this.subscriptions.get(queueName);
      if (subscribers) {
        subscribers.forEach((sub) => {
          sub.eventListener = eventHandler;
        });
      }

      logger.info({ queueName }, 'Started event-driven push');
      return true;
    } catch (error) {
      logger.error({ queueName, error }, 'Failed to setup event-driven push');
      return false;
    }
  }

  private stopEventDrivenPush(queueName: string) {
    if (!this.eventDrivenQueues.has(queueName)) {
      return;
    }

    try {
      const queueInstance = this.queueService.getQueue(queueName);
      if (queueInstance) {
        const emitter = (queueInstance as any).messageAvailableEmitter;
        if (emitter) {
          // Remove all listeners for this queue
          const subscribers = this.subscriptions.get(queueName);
          if (subscribers) {
            subscribers.forEach((sub) => {
              if (sub.eventListener) {
                emitter.removeListener('message-available', sub.eventListener);
              }
            });
          }
        }
      }

      this.eventDrivenQueues.delete(queueName);
      logger.info({ queueName }, 'Stopped event-driven push');
    } catch (error) {
      logger.error({ queueName, error }, 'Failed to stop event-driven push');
    }
  }

  private startQueuePoller(queueName: string) {
    const interval = setInterval(async () => {
      await this.pollQueue(queueName);
    }, 1000); // Poll every 1 second (fallback mode)

    this.messagePollers.set(queueName, interval);
    logger.info({ queueName }, 'Started queue poller (fallback mode)');
  }

  private stopQueuePoller(queueName: string) {
    const interval = this.messagePollers.get(queueName);
    if (interval) {
      clearInterval(interval);
      this.messagePollers.delete(queueName);
      logger.info({ queueName }, 'Stopped queue poller');
    }
  }

  private async pollQueue(queueName: string) {
    const subscribers = this.subscriptions.get(queueName);
    if (!subscribers || subscribers.length === 0) {
      return;
    }

    try {
      // Receive messages (up to 10 at a time)
      const response = await this.queueService.receiveMessage({
        queue_name: queueName,
        max_number_of_messages: 10,
        visibility_timeout: 30,
        wait_time_seconds: 0,
      });

      if (response.messages && response.messages.length > 0) {
        // Distribute messages to subscribers (round-robin)
        response.messages.forEach((message, index) => {
          const subscriber = subscribers[index % subscribers.length];
          this.pushMessageToSubscriber(subscriber, message);
        });
      }
    } catch (error) {
      logger.error({ queueName, error }, 'Failed to poll queue');
    }
  }

  private pushMessageToSubscriber(subscription: QueueSubscription, message: Message) {
    const { ws, clientId, queueName, acknowledgmentEnabled, pendingAcks } = subscription;

    if (ws.readyState !== WebSocket.OPEN) {
      logger.warn({ clientId, queueName }, 'Cannot push message, WebSocket not open');
      return;
    }

    if (acknowledgmentEnabled) {
      pendingAcks.add(message.message_id);
    }

    this.sendToClient(ws, {
      type: 'message',
      queueName,
      message: {
        message_id: message.message_id,
        receipt_handle: message.receipt_handle,
        body: message.body,
        attributes: message.attributes,
        system_attributes: message.system_attributes,
        sent_timestamp: message.sent_timestamp,
      },
      acknowledgmentRequired: acknowledgmentEnabled,
      timestamp: new Date().toISOString(),
    });

    // Auto-delete if acknowledgment not enabled
    if (!acknowledgmentEnabled && message.receipt_handle) {
      this.queueService
        .deleteMessage({
          queue_name: queueName,
          receipt_handle: message.receipt_handle,
        })
        .catch((error) => {
          logger.error({ clientId, queueName, messageId: message.message_id, error }, 'Failed to auto-delete message');
        });
    }
  }

  private sendToClient(ws: WebSocket, data: any) {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(data));
    }
  }

  close() {
    // Stop all pollers
    for (const interval of this.messagePollers.values()) {
      clearInterval(interval);
    }
    this.messagePollers.clear();

    // Stop all event-driven subscriptions
    for (const queueName of this.eventDrivenQueues) {
      this.stopEventDrivenPush(queueName);
    }

    // Close all connections
    this.wss.clients.forEach((client) => {
      client.close();
    });

    this.wss.close();
    logger.info('WebSocket server closed');
  }
}

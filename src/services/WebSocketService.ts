// WebSocket service for real-time message push

import { WebSocket, WebSocketServer } from 'ws';
import type { Server } from 'http';
import { ServiceAuth } from '../api/serviceAuth.js';
import { v4 as uuidv4 } from 'uuid';
import logger from '../logger.js';
import type { QueueService } from './QueueService.js';
import type { Message } from '../types/index.js';
import { type MetricsPort, getDefaultMetricsPort } from './MetricsPort.js';
import {
  attachWsHeartbeat,
  wsSend,
  attachWsErrorHandler,
} from 'distributed-core/transport';
import type { RedisFanoutAdapter } from '../messaging/RedisFanoutAdapter.js';

// WeakMap to store the waitEmitter handler reference on queue objects,
// avoiding the (queue as any).__wsHandler pattern.
const queueWsHandler = new WeakMap<object, () => Promise<void>>();

// ── WebSocket protocol types ───────────────────────────────────────────

interface WsIncomingMessage {
  type: string;
}

interface WsSubscribeMessage extends WsIncomingMessage {
  type: 'subscribe';
  queueName: string;
  acknowledgmentEnabled?: boolean;
}

interface WsUnsubscribeMessage extends WsIncomingMessage {
  type: 'unsubscribe';
  queueName: string;
}

interface WsAckMessage extends WsIncomingMessage {
  type: 'ack';
  messageId: string;
  receiptHandle: string;
}

interface WsOutboundConnected {
  type: 'connected';
  clientId: string;
  timestamp: string;
}

interface WsOutboundPong {
  type: 'pong';
  timestamp: string;
}

interface WsOutboundError {
  type: 'error';
  message: string;
}

interface WsOutboundSubscribed {
  type: 'subscribed';
  queueName: string;
  acknowledgmentEnabled: boolean;
  timestamp: string;
}

interface WsOutboundUnsubscribed {
  type: 'unsubscribed';
  queueName: string;
  timestamp: string;
}

interface WsOutboundAckConfirmed {
  type: 'ack-confirmed';
  messageId: string;
  timestamp: string;
}

interface WsOutboundMessage {
  type: 'message';
  queueName: string;
  message: {
    message_id: string;
    receipt_handle: string;
    body: string;
    attributes: Record<string, string>;
    system_attributes: Record<string, unknown>;
    sent_timestamp: number;
  };
  acknowledgmentRequired: boolean;
  timestamp: string;
}

type WsOutbound =
  | WsOutboundConnected
  | WsOutboundPong
  | WsOutboundError
  | WsOutboundSubscribed
  | WsOutboundUnsubscribed
  | WsOutboundAckConfirmed
  | WsOutboundMessage;

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- Express IncomingMessage typed as any by ws library
type IncomingHttpHeaders = any;

interface QueueSubscription {
  queueName: string;
  clientId: string;
  ws: WebSocket;
  acknowledgmentEnabled: boolean;
  pendingAcks: Set<string>; // Message IDs awaiting acknowledgment
}

export interface WebSocketServiceOptions {
  serviceAuth?: ServiceAuth;
  /** Host's INSECURE_DEV_MODE answer, used only when no serviceAuth is injected. */
  insecure?: boolean;
  disabled?: boolean;
  /**
   * Optional Redis pub/sub adapter for cross-pod fan-out (hub#1015).
   * When provided, the service:
   *   - publishes a `mq:ws:queue:<queueName>` event whenever a local
   *     queue emits `message-available`, so peer pods can poll their
   *     local view of the shared backing store
   *   - subscribes to that channel on first WS subscribe and triggers
   *     `pollQueue` on inbound events
   * When omitted, the service runs purely in-process (current
   * behavior).
   */
  fanout?: RedisFanoutAdapter | null;
  /**
   * Metrics sink for connection / subscription / ack / push counters.
   * When omitted, resolves lazily to whatever `setDefaultMetricsPort`
   * has been wired with at the application boundary (see
   * `src/services/MetricsPort.ts`). Tests can pass a fake to assert
   * on the bump without mutating the shared singleton.
   */
  metrics?: MetricsPort;
}

export class WebSocketService {
  private wss: WebSocketServer;
  private subscriptions: Map<string, QueueSubscription[]> = new Map(); // queueName -> subscribers
  private clientSubscriptions: Map<WebSocket, QueueSubscription> = new Map(); // ws -> subscription
  private queueService: QueueService;
  private messagePollers: Map<string, NodeJS.Timeout> = new Map(); // queueName -> interval
  private fanout: RedisFanoutAdapter | null;
  // Per-queue handler refs (so unsubscribe() can pass the exact
  // function instance back to the fan-out adapter).
  private fanoutHandlers: Map<string, () => void> = new Map();
  // Per-queue local-emit publisher refs (registered on the
  // QueueInstance waitEmitter to forward local 'message-available'
  // events out through Redis to peer pods).
  private fanoutPublishers: Map<string, () => void> = new Map();
  private readonly explicitMetrics?: MetricsPort;

  constructor(server: Server, queueService: QueueService, options: WebSocketServiceOptions = {}) {
    this.queueService = queueService;
    this.fanout = options.fanout ?? null;
    this.explicitMetrics = options.metrics;
    const serviceAuth = options.serviceAuth ?? new ServiceAuth({ insecure: options.insecure });
    this.wss = new WebSocketServer({
      server,
      path: '/ws',
      verifyClient: (info, done) => {
        if (options.disabled) { done(false, 403, 'Queue ACL mode requires HTTP'); return; }
        const result = serviceAuth.verify(info.req);
        if (!result.ok) { done(false, result.status, result.code); return; }
        done(true);
      },
    });

    this.wss.on('connection', (ws, req) => {
      this.handleConnection(ws, req);
    });

    logger.info({ fanout: this.fanout ? 'redis' : 'in-process' }, 'WebSocket server initialized');
  }

  // Lazy resolution mirrors AuditLog / ConsumerGroupManager — lets
  // server/index.ts wire setDefaultMetricsPort after this module is
  // imported, without forcing every construction site to pass a port
  // explicitly.
  private get metrics(): MetricsPort {
    return this.explicitMetrics ?? getDefaultMetricsPort();
  }

  private handleConnection(ws: WebSocket, req: IncomingHttpHeaders) {
    const clientId = uuidv4();
    logger.info({ clientId, url: req.url }, 'WebSocket client connected');

    // Update connection count
    this.metrics.setWsConnectionsActive(this.wss.clients.size);

    // Server-side heartbeat: ping every 30 s to prevent load-balancer / NAT
    // timeout on idle connections. Zombie detection: terminates the socket if
    // no pong arrives within 60 s (2× interval). Returns cleanup fn for 'close'.
    const stopHeartbeat = attachWsHeartbeat(ws);

    // Non-crashing error handler — 'close' fires after 'error' and handles
    // cleanup. Without this listener an uncaught 'error' event crashes Node.
    attachWsErrorHandler(ws, {
      warn: (msg, err) => logger.error({ clientId, err }, msg),
    });

    ws.on('message', (data) => {
      this.handleMessage(ws, clientId, Buffer.from(data as ArrayBuffer));
    });

    ws.on('close', () => {
      // Clear the heartbeat timer to prevent timer leaks after disconnect.
      stopHeartbeat();
      this.handleDisconnect(ws, clientId);
    });

    // Send welcome message
    this.sendToClient(ws, {
      type: 'connected',
      clientId,
      timestamp: new Date().toISOString(),
    });
  }

  private handleMessage(ws: WebSocket, clientId: string, data: Buffer) {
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

  private handleSubscribe(ws: WebSocket, clientId: string, message: WsSubscribeMessage) {
    const { queueName, acknowledgmentEnabled = false } = message;

    if (!queueName) {
      this.sendToClient(ws, { type: 'error', message: 'Missing queueName' });
      return;
    }

    // Check if queue exists
    try {
      const queue = this.queueService.getQueue(queueName);
      if (!queue) {
        throw new Error(`Queue ${queueName} not found`);
      }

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

      // Subscribe to event-driven push using waitEmitter, with polling as fallback
      const isFirstSubscriber = this.subscriptions.get(queueName)!.length === 1;
      if (isFirstSubscriber) {
        const messageAvailableHandler = async () => {
          await this.pollQueue(queueName);
        };
        queue.waitEmitter.on('message-available', messageAvailableHandler);
        queueWsHandler.set(queue, messageAvailableHandler);
        // Long-interval fallback for messages that arrive before subscription
        this.startQueuePoller(queueName, 5000);

        // Cross-pod fan-out (hub#1015): forward local emissions out
        // to peer pods, and subscribe to peers' emissions so they
        // can wake our local pollQueue. Both directions are
        // conditional on the adapter being wired (REDIS_URL set).
        if (this.fanout) {
          const publishToPeers = () => {
            // Best-effort fire-and-forget; errors logged inside adapter.
            void this.fanout!.publish(queueName);
          };
          queue.waitEmitter.on('message-available', publishToPeers);
          this.fanoutPublishers.set(queueName, publishToPeers);

          const handleRemoteEvent = () => {
            // Peer pod signaled new state — re-read our local view of
            // the (shared) backing store and push to local subscribers.
            void this.pollQueue(queueName);
          };
          this.fanoutHandlers.set(queueName, handleRemoteEvent);
          void this.fanout.subscribe(queueName, handleRemoteEvent);
        }
      }

      logger.info({ clientId, queueName, acknowledgmentEnabled }, 'Client subscribed to queue');

      // Update subscription count
      const totalSubs = Array.from(this.subscriptions.values()).reduce((sum, subs) => sum + subs.length, 0);
      this.metrics.setWsSubscriptionsActive(totalSubs);
      this.metrics.setWsSubscribersForQueue(queueName, this.subscriptions.get(queueName)!.length);

      this.sendToClient(ws, {
        type: 'subscribed',
        queueName,
        acknowledgmentEnabled,
        timestamp: new Date().toISOString(),
      });
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Unknown error';
      logger.error({ clientId, queueName, error }, 'Failed to subscribe');
      this.sendToClient(ws, { type: 'error', message });
    }
  }

  private handleUnsubscribe(ws: WebSocket, clientId: string, message: WsUnsubscribeMessage) {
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

        // Stop polling and cleanup event listener if no more subscribers
        if (subscribers.length === 0) {
          this.stopQueuePoller(queueName);
          const queue = this.queueService.getQueue(queueName);
          if (queue && queueWsHandler.has(queue)) {
            queue.waitEmitter.removeListener('message-available', queueWsHandler.get(queue)!);
            queueWsHandler.delete(queue);
          }
          this.detachFanout(queueName);
          this.subscriptions.delete(queueName);
        }
      }
    }

    this.clientSubscriptions.delete(ws);

    logger.info({ clientId, queueName }, 'Client unsubscribed from queue');

    // Update subscription count
    const totalSubs = Array.from(this.subscriptions.values()).reduce((sum, subs) => sum + subs.length, 0);
    this.metrics.setWsSubscriptionsActive(totalSubs);
    this.metrics.setWsSubscribersForQueue(queueName, this.subscriptions.get(queueName)?.length ?? 0);

    this.sendToClient(ws, {
      type: 'unsubscribed',
      queueName,
      timestamp: new Date().toISOString(),
    });
  }

  private handleAck(ws: WebSocket, clientId: string, message: WsAckMessage) {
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
        this.metrics.incrementWsAcks();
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
          subscribers.splice(index, 1);

          // Stop polling AND remove the waitEmitter listener when the last
          // subscriber disconnects. handleUnsubscribe already does this, but
          // handleDisconnect previously skipped the waitEmitter cleanup —
          // leaving a dangling EventEmitter listener and a memory leak for
          // every connection that drops without an explicit unsubscribe.
          if (subscribers.length === 0) {
            this.stopQueuePoller(queueName);
            const queue = this.queueService.getQueue(queueName);
            if (queue && queueWsHandler.has(queue)) {
              queue.waitEmitter.removeListener('message-available', queueWsHandler.get(queue)!);
              queueWsHandler.delete(queue);
            }
            this.detachFanout(queueName);
            this.subscriptions.delete(queueName);
          }
        }
      }

      this.clientSubscriptions.delete(ws);
      logger.info({ clientId, queueName }, 'Client disconnected');

      // Update subscription count
      const totalSubs = Array.from(this.subscriptions.values()).reduce((sum, subs) => sum + subs.length, 0);
      this.metrics.setWsSubscriptionsActive(totalSubs);
      this.metrics.setWsSubscribersForQueue(queueName, this.subscriptions.get(queueName)?.length ?? 0);
    } else {
      logger.info({ clientId }, 'Client disconnected (no subscription)');
    }

    // Update connection count
    this.metrics.setWsConnectionsActive(this.wss.clients.size);
  }

  private startQueuePoller(queueName: string, intervalMs = 1000) {
    const interval = setInterval(async () => {
      await this.pollQueue(queueName);
    }, intervalMs);

    this.messagePollers.set(queueName, interval);
    logger.info({ queueName, intervalMs }, 'Started queue poller');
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
        sent_timestamp: Number(message.sent_timestamp),
      },
      acknowledgmentRequired: acknowledgmentEnabled,
      timestamp: new Date().toISOString(),
    });

    this.metrics.incrementWsMessagesPushed();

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

  private sendToClient(ws: WebSocket, data: WsOutbound) {
    // wsSend no-ops when the socket is not OPEN, preventing "WebSocket is not
    // open" errors on concurrent close/send races.
    wsSend(ws, JSON.stringify(data));
  }

  /**
   * Tear down the cross-pod fan-out hooks for a queue once its last
   * WebSocket subscriber has gone away. Idempotent and a no-op when
   * `fanout` is null (in-process mode).
   */
  private detachFanout(queueName: string) {
    const publisher = this.fanoutPublishers.get(queueName);
    if (publisher) {
      const queue = this.queueService.getQueue(queueName);
      if (queue) {
        queue.waitEmitter.removeListener('message-available', publisher);
      }
      this.fanoutPublishers.delete(queueName);
    }
    const handler = this.fanoutHandlers.get(queueName);
    if (handler && this.fanout) {
      void this.fanout.unsubscribe(queueName, handler);
    }
    this.fanoutHandlers.delete(queueName);
  }

  close() {
    // Stop all pollers
    for (const interval of this.messagePollers.values()) {
      clearInterval(interval);
    }
    this.messagePollers.clear();

    // Tear down fan-out wiring (best-effort; adapter.close() handles
    // the underlying client teardown when the owner calls it).
    for (const queueName of Array.from(this.fanoutPublishers.keys())) {
      this.detachFanout(queueName);
    }

    // Close all connections
    this.wss.clients.forEach((client) => {
      client.close();
    });

    this.wss.close();
    logger.info('WebSocket server closed');
  }
}

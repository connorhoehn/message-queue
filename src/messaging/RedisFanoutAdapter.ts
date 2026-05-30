// Redis pub/sub adapter for cross-pod WebSocket fan-out (hub#1015, P5.5).
//
// When two or more MQ pods share a backing store (e.g. DDB via
// managed-nosql-store) and a producer's HTTP send lands on pod B, the
// WebSocket subscribers wired to pod A need a signal to poll their
// local QueueService. The signal travels on a Redis pub/sub channel
// per queue (`mq:ws:queue:<queueName>`), kept narrow on purpose:
// payloads are NOT shipped over Redis — only a one-byte "go look"
// notification. Pod A handles the rest via its existing
// `pollQueue()` path, which is the single authoritative read of
// shared message state.
//
// Opt-in via `REDIS_URL`. When unset, `WebSocketService` skips
// adapter wiring entirely and the service runs in pure in-process
// mode (same behavior as before this commit).

import { Redis } from 'ioredis';
import logger from '../logger.js';

const CHANNEL_PREFIX = 'mq:ws:queue:';

export type FanoutEvent = 'message-available';

export interface RedisPubSubLike {
  publish(channel: string, message: string): Promise<unknown>;
  subscribe(channel: string): Promise<unknown>;
  unsubscribe(channel: string): Promise<unknown>;
  quit(): Promise<unknown>;
  on(event: 'message', listener: (channel: string, message: string) => void): unknown;
  on(event: 'error', listener: (err: Error) => void): unknown;
}

export interface RedisFanoutAdapterOptions {
  /** Redis connection URL (e.g. `redis://host:6379/0`). */
  url: string;
  /**
   * Injection hook for tests: pre-built pub/sub clients. When omitted,
   * the adapter builds its own ioredis clients from `url`.
   */
  pubClient?: RedisPubSubLike;
  subClient?: RedisPubSubLike;
}

type Handler = (event: FanoutEvent) => void;

export class RedisFanoutAdapter {
  private readonly pubClient: RedisPubSubLike;
  private readonly subClient: RedisPubSubLike;
  private readonly handlers = new Map<string, Set<Handler>>();
  private readonly subscribed = new Set<string>();
  private closed = false;

  constructor(options: RedisFanoutAdapterOptions) {
    this.pubClient = options.pubClient ?? buildRedisClient(options.url, 'pub');
    this.subClient = options.subClient ?? buildRedisClient(options.url, 'sub');

    this.pubClient.on('error', (err) => {
      logger.warn({ err, role: 'pub' }, 'Redis fan-out adapter error');
    });
    this.subClient.on('error', (err) => {
      logger.warn({ err, role: 'sub' }, 'Redis fan-out adapter error');
    });

    this.subClient.on('message', (channel: string, message: string) => {
      const queueName = parseQueueName(channel);
      if (!queueName) return;
      const handlers = this.handlers.get(queueName);
      if (!handlers || handlers.size === 0) return;
      const eventType = (message as FanoutEvent) || 'message-available';
      for (const handler of handlers) {
        try {
          handler(eventType);
        } catch (err) {
          logger.error({ err, queueName }, 'Redis fan-out handler threw');
        }
      }
    });
  }

  /**
   * Publish a fan-out event for `queueName`. Best-effort: connection
   * failures are logged but do not propagate, so a degraded Redis
   * cannot wedge the queue path.
   */
  async publish(queueName: string, event: FanoutEvent = 'message-available'): Promise<void> {
    if (this.closed) return;
    try {
      await this.pubClient.publish(channelName(queueName), event);
    } catch (err) {
      logger.warn({ err, queueName }, 'Redis fan-out publish failed');
    }
  }

  /**
   * Register `handler` for fan-out events on `queueName`. On the
   * first handler for a queue, the adapter SUBSCRIBEs to the channel
   * with Redis; subsequent calls are local-only multiplexing.
   */
  async subscribe(queueName: string, handler: Handler): Promise<void> {
    if (this.closed) return;
    let bucket = this.handlers.get(queueName);
    const needsRedisSubscribe = !bucket || bucket.size === 0;
    if (!bucket) {
      bucket = new Set<Handler>();
      this.handlers.set(queueName, bucket);
    }
    bucket.add(handler);
    if (needsRedisSubscribe && !this.subscribed.has(queueName)) {
      try {
        await this.subClient.subscribe(channelName(queueName));
        this.subscribed.add(queueName);
      } catch (err) {
        logger.warn({ err, queueName }, 'Redis fan-out subscribe failed');
      }
    }
  }

  /**
   * Remove `handler` from `queueName`. If no handlers remain for
   * the queue, UNSUBSCRIBE from the underlying Redis channel.
   */
  async unsubscribe(queueName: string, handler: Handler): Promise<void> {
    if (this.closed) return;
    const bucket = this.handlers.get(queueName);
    if (!bucket) return;
    bucket.delete(handler);
    if (bucket.size === 0) {
      this.handlers.delete(queueName);
      if (this.subscribed.has(queueName)) {
        try {
          await this.subClient.unsubscribe(channelName(queueName));
        } catch (err) {
          logger.warn({ err, queueName }, 'Redis fan-out unsubscribe failed');
        }
        this.subscribed.delete(queueName);
      }
    }
  }

  /** Returns the queues this adapter currently has live handlers for. */
  subscribedQueues(): string[] {
    return Array.from(this.handlers.keys());
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.handlers.clear();
    this.subscribed.clear();
    await Promise.allSettled([this.pubClient.quit(), this.subClient.quit()]);
  }
}

function buildRedisClient(url: string, role: 'pub' | 'sub'): RedisPubSubLike {
  // lazyConnect=false (default): ioredis connects immediately and
  // queues commands until the socket is ready. Retries are handled
  // by ioredis's built-in exponential backoff; we just log noise.
  const client = new Redis(url, {
    // Cap the retry-on-failure backoff so a Redis outage doesn't
    // produce an unbounded backlog of queued commands. After this
    // many retries ioredis surfaces the error to the caller, which
    // we already catch + log.
    maxRetriesPerRequest: 3,
    connectionName: `mq-ws-fanout-${role}`,
  });
  return client as unknown as RedisPubSubLike;
}

function channelName(queueName: string): string {
  return `${CHANNEL_PREFIX}${queueName}`;
}

function parseQueueName(channel: string): string | null {
  if (!channel.startsWith(CHANNEL_PREFIX)) return null;
  return channel.slice(CHANNEL_PREFIX.length);
}

export const __testing = { channelName, parseQueueName, CHANNEL_PREFIX };

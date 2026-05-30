// Unit tests for RedisFanoutAdapter.
//
// Uses injected fake pub/sub clients so the suite does not need a
// running Redis. The end-to-end real-Redis path is covered by the
// gated `test/integration/ws-redis-fanout.test.ts` integration test.

import { jest } from '@jest/globals';
import { EventEmitter } from 'events';
import { RedisFanoutAdapter, __testing, type RedisPubSubLike } from '../RedisFanoutAdapter.js';

class FakeRedisClient extends EventEmitter implements RedisPubSubLike {
  publish = jest.fn<RedisPubSubLike['publish']>().mockResolvedValue(1);
  subscribe = jest.fn<RedisPubSubLike['subscribe']>().mockResolvedValue(undefined);
  unsubscribe = jest.fn<RedisPubSubLike['unsubscribe']>().mockResolvedValue(undefined);
  quit = jest.fn<RedisPubSubLike['quit']>().mockResolvedValue('OK');
}

function build() {
  const pubClient = new FakeRedisClient();
  const subClient = new FakeRedisClient();
  const adapter = new RedisFanoutAdapter({
    url: 'redis://unused-for-fakes',
    pubClient,
    subClient,
  });
  return { adapter, pubClient, subClient };
}

describe('RedisFanoutAdapter', () => {
  it('publishes the canonical channel name and event payload', async () => {
    const { adapter, pubClient } = build();

    await adapter.publish('orders');

    expect(pubClient.publish).toHaveBeenCalledWith('mq:ws:queue:orders', 'message-available');
    await adapter.close();
  });

  it('publish swallows errors so a degraded Redis never wedges the queue path', async () => {
    const { adapter, pubClient } = build();
    pubClient.publish.mockRejectedValueOnce(new Error('connection refused'));

    await expect(adapter.publish('orders')).resolves.toBeUndefined();
    await adapter.close();
  });

  it('subscribes to Redis only on the first handler per queue', async () => {
    const { adapter, subClient } = build();
    const handler1 = jest.fn();
    const handler2 = jest.fn();

    await adapter.subscribe('orders', handler1);
    await adapter.subscribe('orders', handler2);

    expect(subClient.subscribe).toHaveBeenCalledTimes(1);
    expect(subClient.subscribe).toHaveBeenCalledWith('mq:ws:queue:orders');
    await adapter.close();
  });

  it('routes inbound messages to every handler registered for the queue', async () => {
    const { adapter, subClient } = build();
    const handler1 = jest.fn();
    const handler2 = jest.fn();
    await adapter.subscribe('orders', handler1);
    await adapter.subscribe('orders', handler2);

    // Simulate Redis pushing a message on the subscribed channel.
    subClient.emit('message', 'mq:ws:queue:orders', 'message-available');

    expect(handler1).toHaveBeenCalledWith('message-available');
    expect(handler2).toHaveBeenCalledWith('message-available');
    await adapter.close();
  });

  it('ignores messages on channels that do not match the MQ prefix', async () => {
    const { adapter, subClient } = build();
    const handler = jest.fn();
    await adapter.subscribe('orders', handler);

    subClient.emit('message', 'some-other-app:foo', 'message-available');

    expect(handler).not.toHaveBeenCalled();
    await adapter.close();
  });

  it('isolates handlers across queues', async () => {
    const { adapter, subClient } = build();
    const ordersHandler = jest.fn();
    const ledgerHandler = jest.fn();
    await adapter.subscribe('orders', ordersHandler);
    await adapter.subscribe('ledger', ledgerHandler);

    subClient.emit('message', 'mq:ws:queue:orders', 'message-available');

    expect(ordersHandler).toHaveBeenCalledTimes(1);
    expect(ledgerHandler).not.toHaveBeenCalled();
    await adapter.close();
  });

  it('a throwing handler does not block sibling handlers from receiving the event', async () => {
    const { adapter, subClient } = build();
    const throwing = jest.fn(() => {
      throw new Error('handler exploded');
    });
    const stable = jest.fn();
    await adapter.subscribe('orders', throwing);
    await adapter.subscribe('orders', stable);

    subClient.emit('message', 'mq:ws:queue:orders', 'message-available');

    expect(throwing).toHaveBeenCalled();
    expect(stable).toHaveBeenCalledWith('message-available');
    await adapter.close();
  });

  it('unsubscribes from the underlying Redis channel only when the last handler is removed', async () => {
    const { adapter, subClient } = build();
    const h1 = jest.fn();
    const h2 = jest.fn();
    await adapter.subscribe('orders', h1);
    await adapter.subscribe('orders', h2);

    await adapter.unsubscribe('orders', h1);
    expect(subClient.unsubscribe).not.toHaveBeenCalled();

    await adapter.unsubscribe('orders', h2);
    expect(subClient.unsubscribe).toHaveBeenCalledWith('mq:ws:queue:orders');
    await adapter.close();
  });

  it('subscribedQueues() reflects the live handler set', async () => {
    const { adapter } = build();
    const h = jest.fn();
    await adapter.subscribe('orders', h);
    await adapter.subscribe('ledger', h);

    expect(adapter.subscribedQueues().sort()).toEqual(['ledger', 'orders']);

    await adapter.unsubscribe('orders', h);
    expect(adapter.subscribedQueues()).toEqual(['ledger']);

    await adapter.close();
  });

  it('close() makes the adapter inert — subsequent ops are no-ops', async () => {
    const { adapter, pubClient, subClient } = build();
    await adapter.close();

    pubClient.publish.mockClear();
    subClient.subscribe.mockClear();

    await adapter.publish('orders');
    await adapter.subscribe('orders', jest.fn());

    expect(pubClient.publish).not.toHaveBeenCalled();
    expect(subClient.subscribe).not.toHaveBeenCalled();
  });

  it('channel naming is the documented `mq:ws:queue:<name>` shape', () => {
    expect(__testing.channelName('orders')).toBe('mq:ws:queue:orders');
    expect(__testing.parseQueueName('mq:ws:queue:orders')).toBe('orders');
    expect(__testing.parseQueueName('other:foo')).toBeNull();
  });
});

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

  it('pubClient error events are logged and never escape to the caller', () => {
    const { adapter, pubClient } = build();

    // ioredis surfaces transport faults via 'error'. The adapter must
    // never let that crash the host process — we just warn + carry on.
    expect(() => pubClient.emit('error', new Error('pub socket gone'))).not.toThrow();

    return adapter.close();
  });

  it('subClient error events are logged and never escape to the caller', () => {
    const { adapter, subClient } = build();

    expect(() => subClient.emit('error', new Error('sub socket gone'))).not.toThrow();

    return adapter.close();
  });

  it('subscribe swallows a failing Redis SUBSCRIBE so a degraded Redis cannot wedge new wiring', async () => {
    const { adapter, subClient } = build();
    subClient.subscribe.mockRejectedValueOnce(new Error('NOAUTH'));
    const handler = jest.fn();

    await expect(adapter.subscribe('orders', handler)).resolves.toBeUndefined();

    // Even though Redis SUBSCRIBE failed, the local handler bucket is
    // populated — the next successful subscribe (e.g. after a Redis
    // recovery) on a different queue should still register cleanly.
    expect(adapter.subscribedQueues()).toEqual(['orders']);

    await adapter.close();
  });

  it('unsubscribe swallows a failing Redis UNSUBSCRIBE and still clears the local bucket', async () => {
    const { adapter, subClient } = build();
    const handler = jest.fn();
    await adapter.subscribe('orders', handler);
    subClient.unsubscribe.mockRejectedValueOnce(new Error('connection reset'));

    await expect(adapter.unsubscribe('orders', handler)).resolves.toBeUndefined();

    // Bucket is gone even though the Redis side errored — the adapter's
    // bookkeeping must not get stuck in a half-subscribed state.
    expect(adapter.subscribedQueues()).toEqual([]);

    await adapter.close();
  });

  it('drops inbound messages on MQ-prefixed channels that no longer have handlers', async () => {
    const { adapter, subClient } = build();
    // Wire one queue so the 'message' listener has something to walk,
    // then emit on a different MQ-prefixed channel with no handler map
    // entry — this is the in-flight "subscribed, then unsubscribed"
    // race the adapter must absorb silently.
    await adapter.subscribe('ledger', jest.fn());

    expect(() =>
      subClient.emit('message', 'mq:ws:queue:orders', 'message-available'),
    ).not.toThrow();

    await adapter.close();
  });

  it('falls back to "message-available" when the inbound payload is empty', async () => {
    const { adapter, subClient } = build();
    const handler = jest.fn();
    await adapter.subscribe('orders', handler);

    // Empty-string payload exercises the `|| 'message-available'` fallback —
    // protects callers from ever seeing an empty FanoutEvent.
    subClient.emit('message', 'mq:ws:queue:orders', '');

    expect(handler).toHaveBeenCalledWith('message-available');
    await adapter.close();
  });

  it('unsubscribe on a queue that was never subscribed is a no-op', async () => {
    const { adapter, subClient } = build();

    await expect(adapter.unsubscribe('orders', jest.fn())).resolves.toBeUndefined();

    expect(subClient.unsubscribe).not.toHaveBeenCalled();
    await adapter.close();
  });

  it('close() is idempotent — repeated calls do not re-quit the Redis clients', async () => {
    const { adapter, pubClient, subClient } = build();
    await adapter.close();
    pubClient.quit.mockClear();
    subClient.quit.mockClear();

    await adapter.close();

    expect(pubClient.quit).not.toHaveBeenCalled();
    expect(subClient.quit).not.toHaveBeenCalled();
  });

  it('unsubscribing the last handler when the initial Redis SUBSCRIBE failed skips the Redis UNSUBSCRIBE', async () => {
    const { adapter, subClient } = build();
    subClient.subscribe.mockRejectedValueOnce(new Error('NOAUTH'));
    const handler = jest.fn();
    await adapter.subscribe('orders', handler); // Redis SUBSCRIBE rejected — queue stays out of `subscribed`
    subClient.unsubscribe.mockClear();

    await adapter.unsubscribe('orders', handler);

    // No Redis UNSUBSCRIBE: we never successfully SUBSCRIBEd, so there's
    // nothing to tear down. Sending it anyway would log a spurious error.
    expect(subClient.unsubscribe).not.toHaveBeenCalled();
    expect(adapter.subscribedQueues()).toEqual([]);

    await adapter.close();
  });
});

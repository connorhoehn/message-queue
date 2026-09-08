// Unit tests for WebSocketService

import http from 'http';
import { jest } from '@jest/globals';
import { WebSocketServer } from 'ws';
import type { MetricsPort } from '../MetricsPort.js';
import type { QueueService } from '../QueueService.js';
import type { QueueInstance } from '../QueueInstance.js';

// ---------------------------------------------------------------------------
// Mock distributed-core/transport so heartbeat tests can assert on
// attachWsHeartbeat / attachWsErrorHandler / wsSend contracts without
// depending on real timers or network infrastructure.
// ---------------------------------------------------------------------------

const mockStopHeartbeat = jest.fn<() => void>();
const mockAttachWsHeartbeat = jest.fn<(ws: any) => () => void>().mockReturnValue(mockStopHeartbeat);
const mockWsSend = jest.fn<(ws: any, data: string) => void>().mockImplementation((ws, data) => {
  // Mirror real wsSend: only send when OPEN (readyState === 1)
  if (ws.readyState === 1) ws.send(data);
});
const mockAttachWsErrorHandler = jest.fn<(ws: any, logger: any) => void>().mockImplementation((ws, logger) => {
  // Mirror real attachWsErrorHandler: attach a non-crashing error listener
  ws.on('error', (err: Error) => {
    if (logger) logger.warn('ws error', err);
  });
});

jest.unstable_mockModule('distributed-core/transport', () => ({
  attachWsHeartbeat: mockAttachWsHeartbeat,
  wsSend: mockWsSend,
  attachWsErrorHandler: mockAttachWsErrorHandler,
  WsConnectionSet: class WsConnectionSet {},
}));

// Dynamic import AFTER mocks (required for ESM mock interop)
const { WebSocketService } = await import('../WebSocketService.js');

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Minimal WebSocket stub (readyState=OPEN by default). */
function makeWsStub(readyState = 1 /* WebSocket.OPEN */) {
  const listeners: Record<string, ((...args: any[]) => void)[]> = {};
  return {
    readyState,
    send: jest.fn<(data: string) => void>(),
    close: jest.fn<() => void>(),
    // ws library-level methods used by the server-side heartbeat
    ping: jest.fn<() => void>(),
    terminate: jest.fn<() => void>(),
    on(event: string, cb: (...args: any[]) => void) {
      (listeners[event] ??= []).push(cb);
    },
    emit(event: string, ...args: any[]) {
      (listeners[event] ?? []).forEach((cb) => cb(...args));
    },
  };
}

/** Parse the last JSON payload sent to a ws stub. */
function lastSent(ws: ReturnType<typeof makeWsStub>) {
  const calls = (ws.send as jest.MockedFunction<any>).mock.calls;
  if (calls.length === 0) return undefined;
  return JSON.parse(calls[calls.length - 1][0] as string);
}

/** Build a minimal QueueService mock. */
function makeQueueService(queues: Record<string, Partial<QueueInstance>> = {}): QueueService {
  return {
    getQueue(name: string) {
      return (queues[name] ?? undefined) as QueueInstance | undefined;
    },
    receiveMessage: jest.fn<QueueService['receiveMessage']>().mockResolvedValue({ messages: [] } as any),
    deleteMessage: jest.fn<QueueService['deleteMessage']>().mockResolvedValue({} as any),
  } as unknown as QueueService;
}

/** Build a minimal QueueInstance stub. */
function makeQueueInstance(): Partial<QueueInstance> & { on: jest.Mock; removeListener: jest.Mock } {
  const emitter = { on: jest.fn(), removeListener: jest.fn(), emit: jest.fn() };
  return {
    on: jest.fn(),
    removeListener: jest.fn(),
    waitEmitter: emitter as any,
    getConfig: jest.fn().mockReturnValue({}) as any,
  };
}

// ---------------------------------------------------------------------------
// Fake MetricsPort — injected into WebSocketService instead of mutating
// the api/metrics singleton. Lives at module scope so each test can read
// the spies set up in beforeEach.
// ---------------------------------------------------------------------------
type FakeMetrics = MetricsPort & {
  setWsConnectionsActive: jest.Mock;
  setWsSubscriptionsActive: jest.Mock;
  setWsSubscribersForQueue: jest.Mock;
  incrementWsAcks: jest.Mock;
  incrementWsMessagesPushed: jest.Mock;
};

function makeFakeMetrics(): FakeMetrics {
  const noop = (..._args: any[]) => {};
  return {
    setWsConnectionsActive: jest.fn(noop),
    setWsSubscriptionsActive: jest.fn(noop),
    setWsSubscribersForQueue: jest.fn(noop),
    incrementWsAcks: jest.fn(noop),
    incrementWsMessagesPushed: jest.fn(noop),
    // Unused on WS path — pin to no-ops so the object satisfies MetricsPort.
    incrementAuditEntries: jest.fn(noop),
    incrementAuditFailures: jest.fn(noop),
    incrementRedriveTotal: jest.fn(noop),
    incrementBackpressureEmitted: jest.fn(noop),
    incrementConsumerGroupRebalance: jest.fn(noop),
    setConsumerGroupActiveMembers: jest.fn(noop),
    setConsumerGroupCommittedOffset: jest.fn(noop),
  } as FakeMetrics;
}

let metricsFake: FakeMetrics;

// ---------------------------------------------------------------------------
// Factory: create a WebSocketService with an unlistened HTTP server.
// Returns the service and a helper to inject mock WS connections.
// ---------------------------------------------------------------------------
function buildService(qs?: QueueService, opts: { fanout?: any } = {}) {
  const server = http.createServer();
  const queueService = qs ?? makeQueueService();
  const service = new WebSocketService(server, queueService, {
    fanout: opts.fanout ?? null,
    metrics: metricsFake,
  });

  // Grab the internal WebSocketServer to inject fake connections.
  const wss: WebSocketServer = (service as any).wss;

  function connect(ws = makeWsStub()) {
    wss.emit('connection', ws as any, { url: '/ws' });
    return ws;
  }

  return { service, server, queueService, wss, connect };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

beforeEach(() => {
  metricsFake = makeFakeMetrics();
  jest.useFakeTimers();
  mockStopHeartbeat.mockClear();
  mockAttachWsHeartbeat.mockClear();
  mockWsSend.mockClear();
  mockAttachWsErrorHandler.mockClear();
});

afterEach(() => {
  jest.useRealTimers();
  jest.restoreAllMocks();
});

// -------------------------------------------------------------------------
// Connection lifecycle
// -------------------------------------------------------------------------

describe('connection lifecycle', () => {
  it('sends a "connected" welcome message on new connection', () => {
    const { connect } = buildService();
    const ws = connect();

    const payload = lastSent(ws);
    expect(payload).toBeDefined();
    expect(payload.type).toBe('connected');
    expect(typeof payload.clientId).toBe('string');
    expect(typeof payload.timestamp).toBe('string');
  });

  it('updates connection count metric on connect', () => {
    const { connect } = buildService();
    connect();
    expect(metricsFake.setWsConnectionsActive).toHaveBeenCalled();
  });

  it('updates connection count metric on disconnect', () => {
    const { connect } = buildService();
    const ws = connect();

    metricsFake.setWsConnectionsActive.mockClear();
    ws.emit('close');
    expect(metricsFake.setWsConnectionsActive).toHaveBeenCalled();
  });

  it('handles disconnect of client with no subscription gracefully', () => {
    const { connect } = buildService();
    const ws = connect();

    // Close without subscribing — should not throw
    expect(() => ws.emit('close')).not.toThrow();
  });
});

// -------------------------------------------------------------------------
// Unknown / malformed messages
// -------------------------------------------------------------------------

describe('message parsing', () => {
  it('sends error on unknown message type', () => {
    const { connect } = buildService();
    const ws = connect();
    ws.emit('message', JSON.stringify({ type: 'noop' }));

    const reply = lastSent(ws);
    expect(reply.type).toBe('error');
    expect(reply.message).toMatch(/unknown message type/i);
  });

  it('sends error on invalid JSON', () => {
    const { connect } = buildService();
    const ws = connect();
    ws.emit('message', 'not-json{{{');

    const reply = lastSent(ws);
    expect(reply.type).toBe('error');
    expect(reply.message).toMatch(/invalid message format/i);
  });

  it('responds to ping with pong', () => {
    const { connect } = buildService();
    const ws = connect();
    ws.emit('message', JSON.stringify({ type: 'ping' }));

    const reply = lastSent(ws);
    expect(reply.type).toBe('pong');
    expect(typeof reply.timestamp).toBe('string');
  });
});

// -------------------------------------------------------------------------
// Subscribe
// -------------------------------------------------------------------------

describe('subscribe', () => {
  it('sends error when queueName is missing', () => {
    const { connect } = buildService();
    const ws = connect();
    ws.emit('message', JSON.stringify({ type: 'subscribe' }));

    const reply = lastSent(ws);
    expect(reply.type).toBe('error');
    expect(reply.message).toMatch(/missing queueName/i);
  });

  it('sends error when queue does not exist', () => {
    const qs = makeQueueService(); // no queues registered
    const { connect } = buildService(qs);
    const ws = connect();
    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'ghost-queue' }));

    const reply = lastSent(ws);
    expect(reply.type).toBe('error');
  });

  it('sends subscribed confirmation on success', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'my-queue': queue });
    const { connect } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'my-queue' }));

    const reply = lastSent(ws);
    expect(reply.type).toBe('subscribed');
    expect(reply.queueName).toBe('my-queue');
    expect(reply.acknowledgmentEnabled).toBe(false);
  });

  it('stores subscription in internal maps', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'my-queue': queue });
    const { connect, service } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'my-queue' }));

    const subscriptions: Map<string, any[]> = (service as any).subscriptions;
    expect(subscriptions.has('my-queue')).toBe(true);
    expect(subscriptions.get('my-queue')).toHaveLength(1);
  });

  it('updates subscription count metric on subscribe', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'my-queue': queue });
    const { connect } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'my-queue' }));
    expect(metricsFake.setWsSubscriptionsActive).toHaveBeenCalledWith(1);
  });

  it('starts a poller for the queue on first subscriber', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'my-queue': queue });
    const { connect, service } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'my-queue' }));

    const pollers: Map<string, any> = (service as any).messagePollers;
    expect(pollers.has('my-queue')).toBe(true);
  });

  it('subscribes with acknowledgmentEnabled=true when requested', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'my-queue': queue });
    const { connect, service } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'my-queue', acknowledgmentEnabled: true }));

    const subscriptions: Map<string, any[]> = (service as any).subscriptions;
    const sub = subscriptions.get('my-queue')![0];
    expect(sub.acknowledgmentEnabled).toBe(true);
  });

  it('allows multiple clients to subscribe to the same queue', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    const { connect, service } = buildService(qs);

    const ws1 = connect();
    const ws2 = connect();

    ws1.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    ws2.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));

    const subscriptions: Map<string, any[]> = (service as any).subscriptions;
    expect(subscriptions.get('q')).toHaveLength(2);
  });
});

// -------------------------------------------------------------------------
// Unsubscribe
// -------------------------------------------------------------------------

describe('unsubscribe', () => {
  it('sends error when queueName is missing', () => {
    const { connect } = buildService();
    const ws = connect();
    ws.emit('message', JSON.stringify({ type: 'unsubscribe' }));

    const reply = lastSent(ws);
    expect(reply.type).toBe('error');
    expect(reply.message).toMatch(/missing queueName/i);
  });

  it('removes subscription and sends confirmation', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    const { connect, service } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    ws.emit('message', JSON.stringify({ type: 'unsubscribe', queueName: 'q' }));

    const subscriptions: Map<string, any[]> = (service as any).subscriptions;
    expect(subscriptions.has('q')).toBe(false);

    const reply = lastSent(ws);
    expect(reply.type).toBe('unsubscribed');
    expect(reply.queueName).toBe('q');
  });

  it('stops the poller when last subscriber leaves', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    const { connect, service } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    ws.emit('message', JSON.stringify({ type: 'unsubscribe', queueName: 'q' }));

    const pollers: Map<string, any> = (service as any).messagePollers;
    expect(pollers.has('q')).toBe(false);
  });

  it('updates subscription count metric on unsubscribe', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    const { connect } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    metricsFake.setWsSubscriptionsActive.mockClear();

    ws.emit('message', JSON.stringify({ type: 'unsubscribe', queueName: 'q' }));
    expect(metricsFake.setWsSubscriptionsActive).toHaveBeenCalledWith(0);
  });
});

// -------------------------------------------------------------------------
// Per-queue subscriber gauge (mq_websocket_subscribers{queue})
// -------------------------------------------------------------------------

describe('per-queue subscriber gauge', () => {
  it('records per-queue count on subscribe', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q1': queue });
    const { connect } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q1' }));
    expect(metricsFake.setWsSubscribersForQueue).toHaveBeenCalledWith('q1', 1);
  });

  it('records per-queue count for multiple concurrent subscribers', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q1': queue });
    const { connect } = buildService(qs);
    const wsA = connect();
    const wsB = connect();

    wsA.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q1' }));
    wsB.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q1' }));

    expect(metricsFake.setWsSubscribersForQueue).toHaveBeenLastCalledWith('q1', 2);
  });

  it('drops per-queue count to 0 on unsubscribe', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q1': queue });
    const { connect } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q1' }));
    metricsFake.setWsSubscribersForQueue.mockClear();

    ws.emit('message', JSON.stringify({ type: 'unsubscribe', queueName: 'q1' }));
    expect(metricsFake.setWsSubscribersForQueue).toHaveBeenCalledWith('q1', 0);
  });

  it('drops per-queue count to 0 on disconnect of last subscriber', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q1': queue });
    const { connect } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q1' }));
    metricsFake.setWsSubscribersForQueue.mockClear();

    ws.emit('close');
    expect(metricsFake.setWsSubscribersForQueue).toHaveBeenCalledWith('q1', 0);
  });
});

// -------------------------------------------------------------------------
// Ack
// -------------------------------------------------------------------------

describe('ack', () => {
  it('sends error when messageId or receiptHandle missing', () => {
    const { connect } = buildService();
    const ws = connect();
    ws.emit('message', JSON.stringify({ type: 'ack', messageId: 'id-1' })); // missing receiptHandle

    const reply = lastSent(ws);
    expect(reply.type).toBe('error');
    expect(reply.message).toMatch(/missing messageId or receiptHandle/i);
  });

  it('sends error when there is no active subscription', () => {
    const { connect } = buildService();
    const ws = connect();
    ws.emit('message', JSON.stringify({ type: 'ack', messageId: 'id-1', receiptHandle: 'rh-1' }));

    const reply = lastSent(ws);
    expect(reply.type).toBe('error');
    expect(reply.message).toMatch(/no active subscription/i);
  });

  it('deletes the message and confirms ack', async () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    const { connect } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q', acknowledgmentEnabled: true }));
    ws.emit('message', JSON.stringify({ type: 'ack', messageId: 'msg-1', receiptHandle: 'rh-abc' }));

    // deleteMessage is async — flush microtasks
    await Promise.resolve();

    expect(qs.deleteMessage).toHaveBeenCalledWith({ queue_name: 'q', receipt_handle: 'rh-abc' });

    const reply = lastSent(ws);
    expect(reply.type).toBe('ack-confirmed');
    expect(reply.messageId).toBe('msg-1');
  });
});

// -------------------------------------------------------------------------
// Disconnect cleanup
// -------------------------------------------------------------------------

describe('disconnect cleanup', () => {
  it('removes subscription when subscribed client disconnects', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    const { connect, service } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    ws.emit('close');

    const subscriptions: Map<string, any[]> = (service as any).subscriptions;
    expect(subscriptions.has('q')).toBe(false);

    const clientSubscriptions: Map<any, any> = (service as any).clientSubscriptions;
    expect(clientSubscriptions.size).toBe(0);
  });

  it('stops poller when subscribed client disconnects', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    const { connect, service } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    ws.emit('close');

    const pollers: Map<string, any> = (service as any).messagePollers;
    expect(pollers.has('q')).toBe(false);
  });
});

// -------------------------------------------------------------------------
// Message push (pollQueue / pushMessageToSubscriber)
// -------------------------------------------------------------------------

describe('message push', () => {
  it('does not push when no subscribers', async () => {
    const qs = makeQueueService({ 'q': makeQueueInstance() });
    const { service } = buildService(qs);

    await (service as any).pollQueue('q');
    expect(qs.receiveMessage).not.toHaveBeenCalled();
  });

  it('calls receiveMessage and pushes to subscriber', async () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    (qs.receiveMessage as jest.Mock).mockResolvedValue({
      messages: [
        {
          message_id: 'id-1',
          receipt_handle: 'rh-1',
          body: '{"hello":"world"}',
          attributes: {},
          system_attributes: {},
          sent_timestamp: new Date().toISOString(),
        },
      ],
    } as any);

    const { connect, service } = buildService(qs);
    const ws = connect();
    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));

    await (service as any).pollQueue('q');

    const reply = lastSent(ws);
    expect(reply.type).toBe('message');
    expect(reply.queueName).toBe('q');
    expect(reply.message.message_id).toBe('id-1');
  });

  it('does not push to closed WebSocket', async () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    (qs.receiveMessage as jest.Mock).mockResolvedValue({
      messages: [
        {
          message_id: 'id-1',
          receipt_handle: 'rh-1',
          body: 'test',
          attributes: {},
          system_attributes: {},
          sent_timestamp: new Date().toISOString(),
        },
      ],
    } as any);

    const { connect, service } = buildService(qs);
    const closedWs = makeWsStub(3 /* WebSocket.CLOSED */);
    // Inject a closed-ws subscription directly into internal state
    const subscription = {
      queueName: 'q',
      clientId: 'test-client',
      ws: closedWs as any,
      acknowledgmentEnabled: false,
      pendingAcks: new Set(),
    };
    (service as any).subscriptions.set('q', [subscription]);
    (service as any).clientSubscriptions.set(closedWs as any, subscription);

    await (service as any).pollQueue('q');

    // send should NOT have been called since ws is closed
    expect(closedWs.send).not.toHaveBeenCalled();
  });

  it('auto-deletes message when acknowledgment not enabled', async () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    (qs.receiveMessage as jest.Mock).mockResolvedValue({
      messages: [
        {
          message_id: 'id-auto',
          receipt_handle: 'rh-auto',
          body: 'body',
          attributes: {},
          system_attributes: {},
          sent_timestamp: new Date().toISOString(),
        },
      ],
    } as any);

    const { connect, service } = buildService(qs);
    const ws = connect();
    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q', acknowledgmentEnabled: false }));

    await (service as any).pollQueue('q');
    await Promise.resolve(); // flush deleteMessage promise

    expect(qs.deleteMessage).toHaveBeenCalledWith({ queue_name: 'q', receipt_handle: 'rh-auto' });
  });

  it('does NOT auto-delete when acknowledgment is enabled', async () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    (qs.receiveMessage as jest.Mock).mockResolvedValue({
      messages: [
        {
          message_id: 'id-ack',
          receipt_handle: 'rh-ack',
          body: 'body',
          attributes: {},
          system_attributes: {},
          sent_timestamp: new Date().toISOString(),
        },
      ],
    } as any);

    const { connect, service } = buildService(qs);
    const ws = connect();
    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q', acknowledgmentEnabled: true }));

    await (service as any).pollQueue('q');
    await Promise.resolve();

    expect(qs.deleteMessage).not.toHaveBeenCalled();
  });

  it('distributes messages round-robin across subscribers', async () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    (qs.receiveMessage as jest.Mock).mockResolvedValue({
      messages: [
        { message_id: 'id-1', receipt_handle: 'rh-1', body: 'm1', attributes: {}, system_attributes: {}, sent_timestamp: '' },
        { message_id: 'id-2', receipt_handle: 'rh-2', body: 'm2', attributes: {}, system_attributes: {}, sent_timestamp: '' },
      ],
    } as any);

    const { connect, service } = buildService(qs);
    const ws1 = connect();
    const ws2 = connect();
    ws1.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    ws2.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));

    await (service as any).pollQueue('q');

    // ws1 gets msg[0], ws2 gets msg[1]
    const p1 = lastSent(ws1);
    const p2 = lastSent(ws2);
    expect(p1.message.message_id).toBe('id-1');
    expect(p2.message.message_id).toBe('id-2');
  });
});

// -------------------------------------------------------------------------
// Shutdown / close
// -------------------------------------------------------------------------

describe('close', () => {
  it('clears all pollers on close', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    const { connect, service } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));

    const pollers: Map<string, any> = (service as any).messagePollers;
    expect(pollers.size).toBeGreaterThan(0);

    service.close();
    expect(pollers.size).toBe(0);
  });

  it('no-op close when no clients connected', () => {
    const { service } = buildService();
    expect(() => service.close()).not.toThrow();
  });
});

// -------------------------------------------------------------------------
// Serialization
// -------------------------------------------------------------------------

describe('message serialization', () => {
  it('sendToClient serializes payload as JSON', () => {
    const { connect } = buildService();
    const ws = connect();

    const payload = { type: 'connected', clientId: 'abc', timestamp: '2026-01-01' };
    // Already tested via connect() — verify the format
    const rawCall = (ws.send as jest.MockedFunction<any>).mock.calls[0][0] as string;
    const parsed = JSON.parse(rawCall);
    expect(parsed.type).toBe('connected');
  });

  it('does not call send on a closed WebSocket', () => {
    const { service } = buildService();
    const closedWs = makeWsStub(3 /* CLOSED */);

    (service as any).sendToClient(closedWs as any, { type: 'test' });
    expect(closedWs.send).not.toHaveBeenCalled();
  });
});

// -------------------------------------------------------------------------
// Heartbeat — contract with distributed-core/transport (fix: LB idle timeout)
// -------------------------------------------------------------------------

describe('heartbeat', () => {
  it('attaches a heartbeat on every new connection', () => {
    const { connect } = buildService();
    connect();

    // attachWsHeartbeat from DC must be called once per connection
    expect(mockAttachWsHeartbeat).toHaveBeenCalledTimes(1);
  });

  it('calls the stopHeartbeat cleanup on connection close', () => {
    const { connect } = buildService();
    const ws = connect();

    ws.emit('close');

    // The cleanup function returned by attachWsHeartbeat must be called
    // so the ping interval doesn't leak after disconnect.
    expect(mockStopHeartbeat).toHaveBeenCalledTimes(1);
  });

  it('attaches an error handler on every new connection', () => {
    const { connect } = buildService();
    connect();

    // attachWsErrorHandler from DC must be called once per connection
    expect(mockAttachWsErrorHandler).toHaveBeenCalledTimes(1);
  });

  it('error handler prevents uncaught exceptions from crashing the process', () => {
    const { connect } = buildService();
    const ws = connect();

    // The error event is handled by attachWsErrorHandler; it must not throw.
    expect(() => ws.emit('error', new Error('ECONNRESET'))).not.toThrow();
  });
});

// -------------------------------------------------------------------------
// waitEmitter listener cleanup on disconnect (fix: memory leak)
// -------------------------------------------------------------------------

describe('waitEmitter listener cleanup on disconnect', () => {
  it('removes the waitEmitter listener when the last subscriber disconnects', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    const { connect } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    const emitter = queue.waitEmitter as any;
    expect(emitter.on).toHaveBeenCalledWith('message-available', expect.any(Function));

    // Disconnect without explicit unsubscribe — the dangling listener must
    // be removed from the queue's waitEmitter to avoid a memory leak.
    ws.emit('close');

    expect(emitter.removeListener).toHaveBeenCalledWith('message-available', expect.any(Function));
  });

  it('does NOT remove the listener when a second subscriber is still connected', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ 'q': queue });
    const { connect } = buildService(qs);

    const ws1 = connect();
    const ws2 = connect();

    ws1.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    ws2.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));

    // Only ws1 disconnects — ws2 is still subscribed, listener must stay.
    ws1.emit('close');

    const emitter = queue.waitEmitter as any;
    expect(emitter.removeListener).not.toHaveBeenCalled();
  });
});

// -------------------------------------------------------------------------
// Redis fan-out wiring (hub#1015, P5.5)
// -------------------------------------------------------------------------

import { EventEmitter as RealEventEmitter } from 'events';

/**
 * Build a QueueInstance stub backed by a *real* EventEmitter so we
 * can drive 'message-available' through the normal listener path and
 * observe what the fan-out wiring does.
 */
function makeRealEmitterQueueInstance(): Partial<QueueInstance> {
  return {
    waitEmitter: new RealEventEmitter() as any,
    getConfig: jest.fn().mockReturnValue({}) as any,
  };
}

function makeFakeFanoutAdapter() {
  return {
    publish: jest.fn<(queueName: string) => Promise<void>>().mockResolvedValue(undefined),
    subscribe: jest.fn<(queueName: string, h: (e: string) => void) => Promise<void>>().mockResolvedValue(undefined),
    unsubscribe: jest.fn<(queueName: string, h: (e: string) => void) => Promise<void>>().mockResolvedValue(undefined),
    close: jest.fn<() => Promise<void>>().mockResolvedValue(undefined),
    subscribedQueues: jest.fn<() => string[]>().mockReturnValue([]),
  };
}

describe('Redis fan-out integration', () => {
  it('does not call adapter methods when no fanout is wired', () => {
    const queue = makeQueueInstance();
    const qs = makeQueueService({ q: queue });
    const { connect } = buildService(qs);
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));

    // No fanout was provided to buildService, so there's nothing to assert
    // against an adapter — just make sure the regular path still works.
    const emitter = queue.waitEmitter as any;
    expect(emitter.on).toHaveBeenCalledWith('message-available', expect.any(Function));
  });

  it('subscribes the adapter to the queue on first WS subscriber', () => {
    const queue = makeRealEmitterQueueInstance();
    const qs = makeQueueService({ q: queue as any });
    const fanout = makeFakeFanoutAdapter();
    const { connect } = buildService(qs, { fanout });
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));

    expect(fanout.subscribe).toHaveBeenCalledWith('q', expect.any(Function));
  });

  it('publishes to the adapter whenever the local queue emits message-available', () => {
    const queue = makeRealEmitterQueueInstance();
    const qs = makeQueueService({ q: queue as any });
    const fanout = makeFakeFanoutAdapter();
    const { connect } = buildService(qs, { fanout });
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));

    // Drive the local emission as the real queue would.
    (queue.waitEmitter as any).emit('message-available');

    expect(fanout.publish).toHaveBeenCalledWith('q');
  });

  it('inbound adapter event triggers a local pollQueue', async () => {
    const queue = makeRealEmitterQueueInstance();
    const qs = makeQueueService({ q: queue as any });
    const fanout = makeFakeFanoutAdapter();
    const { connect, service } = buildService(qs, { fanout });
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    // Spy on the private pollQueue path.
    const pollSpy = jest.spyOn(service as any, 'pollQueue');

    // Pull the handler that the adapter received and invoke it as the
    // adapter would on an inbound Redis message from a peer pod.
    const [, peerHandler] = fanout.subscribe.mock.calls[0] as unknown as [string, (e: string) => void];
    peerHandler('message-available');

    expect(pollSpy).toHaveBeenCalledWith('q');
  });

  it('unsubscribes the adapter when the last WS subscriber disconnects', () => {
    const queue = makeRealEmitterQueueInstance();
    const qs = makeQueueService({ q: queue as any });
    const fanout = makeFakeFanoutAdapter();
    const { connect } = buildService(qs, { fanout });
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    ws.emit('close');

    expect(fanout.unsubscribe).toHaveBeenCalledWith('q', expect.any(Function));
  });

  it('does not re-subscribe the adapter on a second WS subscriber for the same queue', () => {
    const queue = makeRealEmitterQueueInstance();
    const qs = makeQueueService({ q: queue as any });
    const fanout = makeFakeFanoutAdapter();
    const { connect } = buildService(qs, { fanout });

    const ws1 = connect();
    const ws2 = connect();
    ws1.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));
    ws2.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));

    expect(fanout.subscribe).toHaveBeenCalledTimes(1);
  });

  it('close() tears down the fan-out wiring for all queues', () => {
    const queue = makeRealEmitterQueueInstance();
    const qs = makeQueueService({ q: queue as any });
    const fanout = makeFakeFanoutAdapter();
    const { connect, service } = buildService(qs, { fanout });
    const ws = connect();

    ws.emit('message', JSON.stringify({ type: 'subscribe', queueName: 'q' }));

    service.close();

    expect(fanout.unsubscribe).toHaveBeenCalledWith('q', expect.any(Function));
  });
});

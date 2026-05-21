/**
 * Unit tests for the DC ws-stability primitives as used in WebSocketService.
 *
 * All tests use a minimal EventEmitter-based mock — no real WS server or
 * network involved. Timers are controlled via jest fake-timers so tests run
 * in milliseconds.
 */

import { EventEmitter } from 'events';
import { jest } from '@jest/globals';
import {
  attachWsHeartbeat,
  wsSend,
  WsConnectionSet,
  attachWsErrorHandler,
} from 'distributed-core/transport';

// ---------------------------------------------------------------------------
// Minimal WebSocket mock — mirrors the parts of the ws API used by the primitives
// ---------------------------------------------------------------------------
type ReadyState = 0 | 1 | 2 | 3; // CONNECTING | OPEN | CLOSING | CLOSED

class MockWebSocket extends EventEmitter {
  static readonly CONNECTING = 0 as const;
  static readonly OPEN = 1 as const;
  static readonly CLOSING = 2 as const;
  static readonly CLOSED = 3 as const;

  readyState: ReadyState = MockWebSocket.OPEN;

  readonly pings: number[] = [];
  readonly sends: string[] = [];
  readonly terminateCalls: number[] = [];
  readonly closeCalls: Array<[number | undefined, string | undefined]> = [];

  ping(): void {
    this.pings.push(Date.now());
  }

  send(data: string): void {
    if (this.readyState !== MockWebSocket.OPEN) {
      throw new Error(`WebSocket is not open: readyState ${this.readyState}`);
    }
    this.sends.push(data);
  }

  terminate(): void {
    this.terminateCalls.push(Date.now());
    this.readyState = MockWebSocket.CLOSED;
    this.emit('close', 1006, Buffer.from(''));
  }

  close(code?: number, reason?: string): void {
    this.closeCalls.push([code, reason]);
    this.readyState = MockWebSocket.CLOSED;
    this.emit('close', code ?? 1000, Buffer.from(reason ?? ''));
  }

  /** Helper: simulate receiving a pong from the remote peer. */
  simulatePong(): void {
    this.emit('pong');
  }

  /** Helper: simulate a socket error (close fires after error in ws). */
  simulateError(err: Error): void {
    this.emit('error', err);
    this.readyState = MockWebSocket.CLOSED;
    this.emit('close', 1006, Buffer.from(''));
  }
}

// ---------------------------------------------------------------------------
// attachWsHeartbeat
// ---------------------------------------------------------------------------
describe('attachWsHeartbeat', () => {
  beforeEach(() => jest.useFakeTimers());
  afterEach(() => jest.useRealTimers());

  it('sends a ping after one interval when the socket is OPEN', () => {
    const ws = new MockWebSocket();
    attachWsHeartbeat(ws as any, 1000, 3000);

    jest.advanceTimersByTime(1000);

    expect(ws.pings).toHaveLength(1);
  });

  it('does NOT ping when the socket is not OPEN', () => {
    const ws = new MockWebSocket();
    ws.readyState = MockWebSocket.CLOSED;
    attachWsHeartbeat(ws as any, 1000, 3000);

    jest.advanceTimersByTime(1000);

    expect(ws.pings).toHaveLength(0);
  });

  it('terminates the socket when no pong arrives within pongTimeoutMs', () => {
    const ws = new MockWebSocket();
    // intervalMs = 1000, pongTimeoutMs = 1500
    // t=0    → lastPongAt set
    // t=1000 → first tick: elapsed=1000ms ≤ 1500ms, sends ping (no terminate)
    // t=2000 → second tick: elapsed=2000ms > 1500ms, calls terminate()
    attachWsHeartbeat(ws as any, 1000, 1500);

    jest.advanceTimersByTime(2100); // advance past two intervals

    expect(ws.terminateCalls).toHaveLength(1);
  });

  it('does NOT terminate when pongs arrive within the timeout', () => {
    const ws = new MockWebSocket();
    attachWsHeartbeat(ws as any, 1000, 3000);

    // Simulate pong arriving after each ping
    jest.advanceTimersByTime(1000);
    ws.simulatePong();
    jest.advanceTimersByTime(1000);
    ws.simulatePong();
    jest.advanceTimersByTime(1000);
    ws.simulatePong();

    expect(ws.terminateCalls).toHaveLength(0);
    expect(ws.pings).toHaveLength(3);
  });

  it('cleanup function stops the heartbeat timer', () => {
    const ws = new MockWebSocket();
    const stop = attachWsHeartbeat(ws as any, 1000, 3000);

    stop(); // cancel before any timer fires

    jest.advanceTimersByTime(5000);

    expect(ws.pings).toHaveLength(0);
  });
});

// ---------------------------------------------------------------------------
// wsSend
// ---------------------------------------------------------------------------
describe('wsSend', () => {
  it('sends data when the socket is OPEN', () => {
    const ws = new MockWebSocket();
    wsSend(ws as any, '{"type":"hello"}');
    expect(ws.sends).toEqual(['{"type":"hello"}']);
  });

  it('no-ops when the socket is CLOSED (no throw)', () => {
    const ws = new MockWebSocket();
    ws.readyState = MockWebSocket.CLOSED;
    // Must not throw even though send() would throw on a closed socket
    expect(() => wsSend(ws as any, 'data')).not.toThrow();
    expect(ws.sends).toHaveLength(0);
  });

  it('no-ops when the socket is CLOSING', () => {
    const ws = new MockWebSocket();
    ws.readyState = MockWebSocket.CLOSING;
    expect(() => wsSend(ws as any, 'data')).not.toThrow();
    expect(ws.sends).toHaveLength(0);
  });
});

// ---------------------------------------------------------------------------
// WsConnectionSet
// ---------------------------------------------------------------------------
describe('WsConnectionSet', () => {
  it('tracks connections and reports correct size', () => {
    const set = new WsConnectionSet();
    const ws1 = new MockWebSocket();
    const ws2 = new MockWebSocket();

    set.add(ws1 as any);
    set.add(ws2 as any);

    expect(set.size).toBe(2);
  });

  it('removes a connection automatically on close', () => {
    const set = new WsConnectionSet();
    const ws = new MockWebSocket();
    set.add(ws as any);

    expect(set.size).toBe(1);
    ws.close();
    expect(set.size).toBe(0);
  });

  it('removes a connection automatically on error', () => {
    const set = new WsConnectionSet();
    const ws = new MockWebSocket();
    // Attach a listener so the EventEmitter doesn't throw on unhandled error
    ws.on('error', () => {});
    set.add(ws as any);

    ws.simulateError(new Error('network reset'));
    expect(set.size).toBe(0);
  });

  it('broadcasts to all connections except the excluded one', () => {
    const set = new WsConnectionSet();
    const ws1 = new MockWebSocket();
    const ws2 = new MockWebSocket();
    const ws3 = new MockWebSocket();

    set.add(ws1 as any);
    set.add(ws2 as any);
    set.add(ws3 as any);

    set.broadcast('{"type":"update"}', ws2 as any);

    expect(ws1.sends).toEqual(['{"type":"update"}']);
    expect(ws2.sends).toHaveLength(0); // excluded
    expect(ws3.sends).toEqual(['{"type":"update"}']);
  });

  it('closeAll sends close to every tracked connection', () => {
    const set = new WsConnectionSet();
    const ws1 = new MockWebSocket();
    const ws2 = new MockWebSocket();

    set.add(ws1 as any);
    set.add(ws2 as any);

    set.closeAll(1001, 'Going away');

    expect(ws1.closeCalls).toEqual([[1001, 'Going away']]);
    expect(ws2.closeCalls).toEqual([[1001, 'Going away']]);
  });
});

// ---------------------------------------------------------------------------
// attachWsErrorHandler
// ---------------------------------------------------------------------------
describe('attachWsErrorHandler', () => {
  it('does not crash the process when an error event fires', () => {
    const ws = new MockWebSocket();
    attachWsErrorHandler(ws as any);

    // Without the handler an unhandled 'error' event would throw.
    expect(() => ws.emit('error', new Error('connection reset'))).not.toThrow();
  });

  it('calls logger.warn with the error when a logger is provided', () => {
    const ws = new MockWebSocket();
    const mockLogger = { warn: jest.fn() };
    attachWsErrorHandler(ws as any, mockLogger);

    const err = new Error('broken pipe');
    ws.emit('error', err);

    expect(mockLogger.warn).toHaveBeenCalledWith('ws error', err);
  });

  it('silently swallows errors when no logger is provided', () => {
    const ws = new MockWebSocket();
    attachWsErrorHandler(ws as any);

    expect(() => ws.emit('error', new Error('ECONNRESET'))).not.toThrow();
  });
});

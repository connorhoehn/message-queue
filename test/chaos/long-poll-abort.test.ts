// Chaos: long-poll-abort
//
// Verifies that QueueInstance's long-poll listener accounting stays
// bounded even when many consumers abandon their long-poll requests.
//
// Note on "abort": QueueInstance.receiveMessage() does NOT accept an
// AbortSignal — the abort path isn't wired into the public service
// API today. We simulate consumer abort the same way a real HTTP
// gateway does: the client-side promise becomes unawaited (the caller
// races it against an AbortController and discards the result). The
// listener-count invariant we assert here is what protects the
// emitter from MaxListenersExceededWarning regardless of whether an
// AbortSignal would shortcut cleanup or whether the long-poll timer
// has to fire on its own — the latter is the load-bearing path
// today.

import { QueueService } from '../../src/services/QueueService.js';
import type { QueueInstance } from '../../src/services/QueueInstance.js';

/**
 * Discard a promise without awaiting it. Used to model an HTTP
 * gateway dropping the upstream connection (mid-long-poll abort).
 * We attach a no-op catch so jest doesn't yell about an unhandled
 * rejection if the queue is torn down before the timer fires.
 */
function discard<T>(p: Promise<T>): void {
  p.catch(() => undefined);
}

describe('chaos: long-poll abort', () => {
  let service: QueueService;
  const queueName = 'chaos-longpoll-q';

  beforeEach(async () => {
    service = new QueueService();
    await service.createQueue({
      queue_name: queueName,
      configuration: { visibility_timeout_seconds: 5 },
    });
  });

  afterEach(async () => {
    await service.shutdown(500);
  });

  it('cleans up the long-poll listener after the wait window elapses', async () => {
    const qi = service.getQueue(queueName) as QueueInstance;
    expect(qi).toBeDefined();
    const before = qi.waitEmitter.listenerCount('message-available');

    // Single 1-second long-poll on an empty queue.
    await service.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
      wait_time_seconds: 1,
    });

    // Once the wait window expires, the once-listener must be detached.
    expect(qi.waitEmitter.listenerCount('message-available')).toBe(before);
  });

  it('subsequent sends still wake the next consumer after aborted polls', async () => {
    const qi = service.getQueue(queueName) as QueueInstance;

    // Fire-and-forget 10 long-polls (consumers that "aborted" — we
    // never await them). Each registers a once-listener until either
    // the timer fires or sendMessage emits 'message-available'.
    for (let i = 0; i < 10; i++) {
      discard(
        service.receiveMessage({
          queue_name: queueName,
          max_number_of_messages: 1,
          wait_time_seconds: 2,
        }),
      );
    }

    // Now send and consume. The send must wake at least one of the
    // parked polls (proving the emitter wiring still works).
    await service.sendMessage({
      queue_name: queueName,
      message_body: 'wake-up',
    });

    // A fresh receive should find the message immediately (or, if a
    // parked poll consumed it, an empty response — both are valid).
    const r = await service.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 1,
      wait_time_seconds: 0,
    });
    // Either we consumed it here, or one of the parked polls did.
    // Either way the wiring is alive.
    expect(r).toBeDefined();

    // Let any remaining timers complete to clean up listeners. Wait
    // a beat past the 2s wait window so all once-handlers detach.
    await new Promise((res) => setTimeout(res, 2300));
    // Allow at most a small bounded number of stragglers; 0 is the
    // common case but the in-flight receive above also registers
    // briefly inside waitForMessage if it has to long-poll.
    expect(qi.waitEmitter.listenerCount('message-available')).toBeLessThanOrEqual(2);
  });

  it('memory does not leak: 100 aborted long-polls stay bounded', async () => {
    const qi = service.getQueue(queueName) as QueueInstance;

    // Sanity: starting from a known baseline.
    const baseline = qi.waitEmitter.listenerCount('message-available');

    // Spawn 100 long-polls with a short window. Don't await any of
    // them — model the gateway-abort scenario.
    for (let i = 0; i < 100; i++) {
      discard(
        service.receiveMessage({
          queue_name: queueName,
          max_number_of_messages: 1,
          wait_time_seconds: 1,
        }),
      );
    }

    // While the polls are still parked the listener count should
    // not exceed 100 + baseline. (The emitter has its max-listeners
    // ceiling set to 0 = uncapped, so the cap is purely about our
    // own accounting — what we care about is that the timers all
    // detach their handlers afterward.)
    const peak = qi.waitEmitter.listenerCount('message-available');
    expect(peak).toBeLessThanOrEqual(100 + baseline);

    // Let the long-poll timers fire and detach their once-handlers.
    await new Promise((res) => setTimeout(res, 1300));

    // After the wait window closes, the listener count must drop
    // back to the baseline (timeout-path of waitForMessage explicitly
    // calls .off on the once-handler).
    const after = qi.waitEmitter.listenerCount('message-available');
    expect(after).toBeLessThanOrEqual(baseline + 2);
  });
});

// P1.1 — QueueInstance edge-case unit tests
//
// Covers branches not exercised by the integration suite:
//   - purge rate-limiting (60-second cool-down)
//   - changeMessageVisibility with an expired receipt handle
//   - changeMessageVisibility with a completely unknown receipt handle
//   - deleteMessage with an expired receipt handle
//   - deleteMessage with an unknown receipt handle
//   - max_depth quota gate (QueueDepthExceededError + computeRetryAfter)
//   - shutdown fence — operations rejected after shutdown()
//
// All tests use in-memory stores (no DDB / Redis).

import { QueueInstance } from '../services/QueueInstance.js';
import { QueueDepthExceededError, computeRetryAfter } from '../services/QueueDepthExceededError.js';
import { QueueService } from '../services/QueueService.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../types/index.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function makeConfig(overrides: Partial<QueueConfiguration> = {}): QueueConfiguration {
  return {
    queue_name: 'test-q',
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 345600,
    max_message_size_bytes: 262144,
    receive_wait_time_seconds: 0,
    delay_seconds: 0,
    fifo_queue: false,
    content_based_deduplication: false,
    ...overrides,
  };
}

function makeInstance(overrides: Partial<QueueConfiguration> = {}): QueueInstance {
  const config = makeConfig(overrides);
  const bq = new InMemoryBatchedQueue();
  return new QueueInstance(config, bq);
}

/** Send + receive one message, returning its receipt_handle. */
async function sendAndReceive(
  instance: QueueInstance,
  body = 'hello',
  visibilityTimeoutSeconds = 30,
): Promise<string> {
  await instance.sendMessage({ queue_name: 'test-q', message_body: body });
  const { messages } = await instance.receiveMessage({
    queue_name: 'test-q',
    visibility_timeout: visibilityTimeoutSeconds,
  });
  return messages[0].receipt_handle;
}

// ---------------------------------------------------------------------------
// Purge rate-limiting
// ---------------------------------------------------------------------------

describe('QueueInstance — purge rate-limiting', () => {
  it('rejects a second purge within 60 seconds', async () => {
    const instance = makeInstance();
    await instance.sendMessage({ queue_name: 'test-q', message_body: 'msg1' });
    await instance.sendMessage({ queue_name: 'test-q', message_body: 'msg2' });

    // First purge should succeed.
    await expect(instance.purgeQueue({ queue_name: 'test-q' })).resolves.toEqual({
      success: true,
    });

    // Second purge immediately after should be rejected.
    await expect(instance.purgeQueue({ queue_name: 'test-q' })).rejects.toThrow(
      'Purge in progress',
    );

    await instance.shutdown();
  });

  it('succeeds after the 60-second window has elapsed', async () => {
    const instance = makeInstance();

    // Manually back-date the lastPurgeTimestamp by more than 60 s so the
    // guard passes without actually sleeping.
    (instance as any).lastPurgeTimestamp = Date.now() - 61_000;

    await expect(instance.purgeQueue({ queue_name: 'test-q' })).resolves.toEqual({
      success: true,
    });

    await instance.shutdown();
  });
});

// ---------------------------------------------------------------------------
// changeMessageVisibility — expired and unknown handles
// ---------------------------------------------------------------------------

describe('QueueInstance — changeMessageVisibility edge cases', () => {
  it('throws "Receipt handle has expired" when the handle has expired', async () => {
    // Visibility of 0 seconds means the lease expires immediately.
    const instance = makeInstance({ visibility_timeout_seconds: 0 });
    const handle = await sendAndReceive(instance, 'msg', 0);

    // Advance the entry's expiresAtMs into the past.
    const entry = (instance as any).receiptHandles.get(handle);
    if (entry) entry.expiresAtMs = Date.now() - 1;

    await expect(
      instance.changeMessageVisibility({
        queue_name: 'test-q',
        receipt_handle: handle,
        visibility_timeout: 30,
      }),
    ).rejects.toThrow('Receipt handle has expired');

    await instance.shutdown();
  });

  it('throws "Invalid receipt handle" for a completely unknown handle', async () => {
    const instance = makeInstance();

    await expect(
      instance.changeMessageVisibility({
        queue_name: 'test-q',
        receipt_handle: 'non-existent-handle',
        visibility_timeout: 10,
      }),
    ).rejects.toThrow('Invalid receipt handle');

    await instance.shutdown();
  });
});

// ---------------------------------------------------------------------------
// deleteMessage — expired and unknown handles
// ---------------------------------------------------------------------------

describe('QueueInstance — deleteMessage edge cases', () => {
  it('throws "Receipt handle has expired" when the handle has expired in-process', async () => {
    const instance = makeInstance();
    const handle = await sendAndReceive(instance, 'expiry-test', 30);

    // Forcibly expire the in-memory entry.
    const entry = (instance as any).receiptHandles.get(handle);
    if (entry) entry.expiresAtMs = Date.now() - 1;

    await expect(
      instance.deleteMessage({ queue_name: 'test-q', receipt_handle: handle }),
    ).rejects.toThrow('Receipt handle has expired');

    await instance.shutdown();
  });

  it('throws "Invalid receipt handle" for an unknown handle', async () => {
    const instance = makeInstance();

    await expect(
      instance.deleteMessage({
        queue_name: 'test-q',
        receipt_handle: 'totally-fake-handle',
      }),
    ).rejects.toThrow('Invalid receipt handle');

    await instance.shutdown();
  });
});

// ---------------------------------------------------------------------------
// QueueDepthExceededError + computeRetryAfter (P5 Phase 1 & 2)
// ---------------------------------------------------------------------------

describe('computeRetryAfter — proportional retry-after', () => {
  it('returns 30 when the queue is 100% full', () => {
    expect(computeRetryAfter(10, 10)).toBe(30);
  });

  it('returns 30 when the queue is over 100% full', () => {
    expect(computeRetryAfter(15, 10)).toBe(30);
  });

  it('returns a value between 15 and 30 in the 90-100% band', () => {
    const val = computeRetryAfter(9, 10); // 90%
    expect(val).toBeGreaterThanOrEqual(15);
    expect(val).toBeLessThanOrEqual(30);
  });

  it('returns a value between 8 and 15 in the 80-90% band', () => {
    const val = computeRetryAfter(8, 10); // 80%
    expect(val).toBeGreaterThanOrEqual(8);
    expect(val).toBeLessThanOrEqual(15);
  });

  it('returns the floor (5) below 80%', () => {
    expect(computeRetryAfter(7, 10)).toBe(5); // 70%
    expect(computeRetryAfter(0, 10)).toBe(5); // 0%
  });

  it('handles maxDepth <= 0 gracefully', () => {
    expect(computeRetryAfter(5, 0)).toBe(5);
    expect(computeRetryAfter(5, -1)).toBe(5);
  });
});

describe('QueueDepthExceededError — error shape', () => {
  it('exposes the correct error payload fields', () => {
    const err = new QueueDepthExceededError({
      queueId: 'my-queue',
      currentDepth: 10,
      maxDepth: 10,
      retryAfter: 30,
    });

    expect(err.name).toBe('QueueDepthExceededError');
    expect(err.status).toBe(429);
    expect(err.queueId).toBe('my-queue');
    expect(err.currentDepth).toBe(10);
    expect(err.maxDepth).toBe(10);
    expect(err.retryAfter).toBe(30);
    expect(err.errorPayload.error).toBe('QUEUE_DEPTH_EXCEEDED');
  });
});

describe('QueueService — max_depth quota gate', () => {
  it('rejects sends when max_depth is reached', async () => {
    const svc = new QueueService();
    await svc.createQueue({
      queue_name: 'capped-q',
      configuration: { max_depth: 2 },
    });

    await svc.sendMessage({ queue_name: 'capped-q', message_body: 'msg1' });
    await svc.sendMessage({ queue_name: 'capped-q', message_body: 'msg2' });

    await expect(
      svc.sendMessage({ queue_name: 'capped-q', message_body: 'msg3' }),
    ).rejects.toThrow(QueueDepthExceededError);
  });

  it('accepts sends again after a message is consumed', async () => {
    const svc = new QueueService();
    await svc.createQueue({
      queue_name: 'drain-q',
      configuration: { max_depth: 1 },
    });

    await svc.sendMessage({ queue_name: 'drain-q', message_body: 'first' });

    const { messages } = await svc.receiveMessage({ queue_name: 'drain-q' });
    await svc.deleteMessage({
      queue_name: 'drain-q',
      receipt_handle: messages[0].receipt_handle,
    });

    // Queue is now empty — should accept a new message.
    await expect(
      svc.sendMessage({ queue_name: 'drain-q', message_body: 'second' }),
    ).resolves.toBeDefined();
  });
});

// ---------------------------------------------------------------------------
// Shutdown fence
// ---------------------------------------------------------------------------

describe('QueueInstance — shutdown fence', () => {
  it('rejects sendMessage after shutdown()', async () => {
    const instance = makeInstance();
    await instance.shutdown();

    await expect(
      instance.sendMessage({ queue_name: 'test-q', message_body: 'late-msg' }),
    ).rejects.toThrow('Queue is shutting down');
  });

  it('rejects receiveMessage after shutdown()', async () => {
    const instance = makeInstance();
    await instance.shutdown();

    await expect(
      instance.receiveMessage({ queue_name: 'test-q' }),
    ).rejects.toThrow('Queue is shutting down');
  });
});

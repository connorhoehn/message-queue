// Unit tests for WebhookManager

import { jest } from '@jest/globals';
import { WebhookManager } from '../WebhookManager.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

type MockFetch = jest.MockedFunction<typeof fetch>;

function okResponse(): Response {
  return { ok: true, status: 200 } as Response;
}

function errResponse(status = 500): Response {
  return { ok: false, status } as Response;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('WebhookManager', () => {
  let manager: WebhookManager;
  let mockFetch: MockFetch;

  beforeEach(() => {
    jest.useFakeTimers();
    mockFetch = jest.fn<typeof fetch>();
    (global as any).fetch = mockFetch;
    manager = new WebhookManager();
  });

  afterEach(() => {
    manager.shutdown();
    jest.useRealTimers();
  });

  // -------------------------------------------------------------------------
  // Subscription CRUD
  // -------------------------------------------------------------------------

  describe('createWebhook', () => {
    it('returns a unique webhook id', () => {
      const id1 = manager.createWebhook('q1', 'http://example.com/wh', ['queue_depth_exceeded']);
      const id2 = manager.createWebhook('q1', 'http://example.com/wh', ['queue_depth_exceeded']);
      expect(typeof id1).toBe('string');
      expect(id1).not.toBe(id2);
    });

    it('stores subscription as enabled by default', () => {
      manager.createWebhook('q1', 'http://example.com/wh', ['dlq_threshold_exceeded']);
      const subs = manager.getWebhooks('q1');
      expect(subs).toHaveLength(1);
      expect(subs[0].enabled).toBe(true);
    });

    it('stores all provided event types', () => {
      manager.createWebhook('q1', 'http://example.com/wh', [
        'dlq_threshold_exceeded',
        'queue_depth_exceeded',
      ]);
      const subs = manager.getWebhooks('q1');
      expect(subs[0].events).toContain('dlq_threshold_exceeded');
      expect(subs[0].events).toContain('queue_depth_exceeded');
    });

    it('stores optional threshold options', () => {
      manager.createWebhook('q1', 'http://example.com/wh', ['dlq_threshold_exceeded'], {
        dlqThreshold: 10,
        queueDepthThreshold: 100,
      });
      const subs = manager.getWebhooks('q1');
      expect(subs[0].dlq_threshold).toBe(10);
      expect(subs[0].queue_depth_threshold).toBe(100);
    });

    it('stores a created_at ISO timestamp', () => {
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);
      const subs = manager.getWebhooks('q1');
      expect(subs[0].created_at).toMatch(/^\d{4}-\d{2}-\d{2}T/);
    });

    it('isolates subscriptions by queue name', () => {
      manager.createWebhook('qA', 'http://example.com/a', ['message_sent']);
      manager.createWebhook('qB', 'http://example.com/b', ['message_sent']);
      expect(manager.getWebhooks('qA')).toHaveLength(1);
      expect(manager.getWebhooks('qB')).toHaveLength(1);
    });
  });

  describe('getWebhooks', () => {
    it('returns empty array for unknown queue', () => {
      expect(manager.getWebhooks('does-not-exist')).toEqual([]);
    });

    it('returns all subscriptions for a queue', () => {
      manager.createWebhook('q1', 'http://a.test/wh', ['message_sent']);
      manager.createWebhook('q1', 'http://b.test/wh', ['message_sent']);
      expect(manager.getWebhooks('q1')).toHaveLength(2);
    });
  });

  describe('deleteWebhook', () => {
    it('returns true and removes the subscription', () => {
      const id = manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);
      const result = manager.deleteWebhook('q1', id);
      expect(result).toBe(true);
      expect(manager.getWebhooks('q1')).toHaveLength(0);
    });

    it('returns false when webhook does not exist', () => {
      expect(manager.deleteWebhook('q1', 'non-existent-id')).toBe(false);
    });

    it('returns false when queue does not exist', () => {
      expect(manager.deleteWebhook('ghost-queue', 'any-id')).toBe(false);
    });

    it('only removes the targeted webhook, leaving others intact', () => {
      const id1 = manager.createWebhook('q1', 'http://a.test/wh', ['message_sent']);
      manager.createWebhook('q1', 'http://b.test/wh', ['message_sent']);
      manager.deleteWebhook('q1', id1);
      const remaining = manager.getWebhooks('q1');
      expect(remaining).toHaveLength(1);
      expect(remaining[0].url).toBe('http://b.test/wh');
    });
  });

  // -------------------------------------------------------------------------
  // clearAll / getRetryQueueSize
  // -------------------------------------------------------------------------

  describe('clearAll', () => {
    it('removes all subscriptions and clears retry queue', async () => {
      mockFetch.mockResolvedValue(errResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);
      await manager.triggerEvent('q1', 'message_sent', {});
      expect(manager.getRetryQueueSize()).toBe(1);

      manager.clearAll();
      expect(manager.getWebhooks('q1')).toEqual([]);
      expect(manager.getRetryQueueSize()).toBe(0);
    });
  });

  // -------------------------------------------------------------------------
  // triggerEvent — delivery
  // -------------------------------------------------------------------------

  describe('triggerEvent', () => {
    it('delivers payload via POST on first attempt (2xx)', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);

      await manager.triggerEvent('q1', 'message_sent', { foo: 'bar' });

      expect(mockFetch).toHaveBeenCalledTimes(1);
      const [url, init] = mockFetch.mock.calls[0];
      expect(url).toBe('http://example.com/wh');
      expect((init as RequestInit)?.method).toBe('POST');
      const body = JSON.parse((init as RequestInit)?.body as string);
      expect(body.event).toBe('message_sent');
      expect(body.queue_name).toBe('q1');
      expect(body.data).toEqual({ foo: 'bar' });
      // No retry queued on success
      expect(manager.getRetryQueueSize()).toBe(0);
    });

    it('does not deliver when queue has no subscriptions', async () => {
      await manager.triggerEvent('empty-queue', 'message_sent', {});
      expect(mockFetch).not.toHaveBeenCalled();
    });

    it('skips disabled subscriptions', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);
      // Disable the subscription directly via returned reference
      const subs = manager.getWebhooks('q1');
      subs[0].enabled = false;

      await manager.triggerEvent('q1', 'message_sent', {});
      expect(mockFetch).not.toHaveBeenCalled();
    });

    it('skips subscriptions not subscribed to the triggered event', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['dlq_threshold_exceeded']);

      await manager.triggerEvent('q1', 'message_sent', {});
      expect(mockFetch).not.toHaveBeenCalled();
    });

    it('queues for retry when delivery fails with non-2xx', async () => {
      mockFetch.mockResolvedValue(errResponse(503) as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);

      await manager.triggerEvent('q1', 'message_sent', {});
      expect(manager.getRetryQueueSize()).toBe(1);
    });

    it('queues for retry when fetch throws', async () => {
      mockFetch.mockRejectedValue(new Error('connection refused') as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);

      await manager.triggerEvent('q1', 'message_sent', {});
      expect(manager.getRetryQueueSize()).toBe(1);
    });

    // -----------------------------------------------------------------------
    // dlq_threshold_exceeded threshold guard
    // -----------------------------------------------------------------------

    it('skips dlq_threshold_exceeded delivery when dlq_depth is below threshold', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['dlq_threshold_exceeded'], {
        dlqThreshold: 5,
      });

      // Below threshold — should NOT deliver
      await manager.triggerEvent('q1', 'dlq_threshold_exceeded', { dlq_depth: 3 });
      expect(mockFetch).not.toHaveBeenCalled();
    });

    it('delivers dlq_threshold_exceeded when dlq_depth meets threshold', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['dlq_threshold_exceeded'], {
        dlqThreshold: 5,
      });

      await manager.triggerEvent('q1', 'dlq_threshold_exceeded', { dlq_depth: 5 });
      expect(mockFetch).toHaveBeenCalledTimes(1);
    });

    it('delivers dlq_threshold_exceeded when no dlq_threshold set (no guard)', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['dlq_threshold_exceeded']);

      await manager.triggerEvent('q1', 'dlq_threshold_exceeded', { dlq_depth: 0 });
      expect(mockFetch).toHaveBeenCalledTimes(1);
    });

    // -----------------------------------------------------------------------
    // queue_depth_exceeded threshold guard
    // -----------------------------------------------------------------------

    it('skips queue_depth_exceeded delivery when depth is below threshold', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['queue_depth_exceeded'], {
        queueDepthThreshold: 10,
      });

      await manager.triggerEvent('q1', 'queue_depth_exceeded', { queue_depth: 5 });
      expect(mockFetch).not.toHaveBeenCalled();
    });

    it('delivers queue_depth_exceeded when depth meets threshold', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['queue_depth_exceeded'], {
        queueDepthThreshold: 10,
      });

      await manager.triggerEvent('q1', 'queue_depth_exceeded', { queue_depth: 10 });
      expect(mockFetch).toHaveBeenCalledTimes(1);
    });

    it('delivers queue_depth_exceeded when no threshold set', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['queue_depth_exceeded']);

      await manager.triggerEvent('q1', 'queue_depth_exceeded', { queue_depth: 0 });
      expect(mockFetch).toHaveBeenCalledTimes(1);
    });

    // -----------------------------------------------------------------------
    // Multiple subscriptions
    // -----------------------------------------------------------------------

    it('delivers to all matching subscriptions for the queue', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://a.test/wh', ['message_sent']);
      manager.createWebhook('q1', 'http://b.test/wh', ['message_sent']);

      await manager.triggerEvent('q1', 'message_sent', {});
      expect(mockFetch).toHaveBeenCalledTimes(2);
      const urls = mockFetch.mock.calls.map(([url]) => url as string);
      expect(urls).toContain('http://a.test/wh');
      expect(urls).toContain('http://b.test/wh');
    });

    it('independent subscriptions for different queues do not interfere', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('qA', 'http://a.test/wh', ['message_sent']);
      manager.createWebhook('qB', 'http://b.test/wh', ['message_sent']);

      await manager.triggerEvent('qA', 'message_sent', {});
      expect(mockFetch).toHaveBeenCalledTimes(1);
      expect(mockFetch.mock.calls[0][0]).toBe('http://a.test/wh');
    });
  });

  // -------------------------------------------------------------------------
  // Retry / backoff
  // -------------------------------------------------------------------------

  describe('processRetries (via setInterval)', () => {
    it('retries failed delivery after initial backoff window', async () => {
      // First call fails, subsequent calls succeed
      mockFetch
        .mockResolvedValueOnce(errResponse() as any)
        .mockResolvedValue(okResponse() as any);

      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);
      await manager.triggerEvent('q1', 'message_sent', {});

      expect(manager.getRetryQueueSize()).toBe(1);

      // Advance past initialBackoffMs (1 000 ms) AND past the retry interval (5 000 ms)
      await jest.advanceTimersByTimeAsync(6000);

      // Retry should have fired: queue now empty
      expect(manager.getRetryQueueSize()).toBe(0);
      expect(mockFetch).toHaveBeenCalledTimes(2);
    });

    it('drops retry attempt when subscription was deleted before retry fires', async () => {
      mockFetch.mockResolvedValue(errResponse() as any);
      const id = manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);
      await manager.triggerEvent('q1', 'message_sent', {});
      expect(manager.getRetryQueueSize()).toBe(1);

      manager.deleteWebhook('q1', id);

      await jest.advanceTimersByTimeAsync(6000);

      // No additional fetch call — the retry was silently dropped
      expect(mockFetch).toHaveBeenCalledTimes(1);
      expect(manager.getRetryQueueSize()).toBe(0);
    });

    it('re-queues with exponential backoff until maxRetries exhausted', async () => {
      mockFetch.mockResolvedValue(errResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);
      await manager.triggerEvent('q1', 'message_sent', {});

      // Advance a generous 5 minutes to let all 5 retries fire
      await jest.advanceTimersByTimeAsync(5 * 60 * 1000);

      // initial + up to 4 retries = 5 total fetch calls (5th exhausts maxRetries)
      expect(mockFetch.mock.calls.length).toBeGreaterThanOrEqual(5);
      // Retry queue must be empty — nothing re-queued after exhaustion
      expect(manager.getRetryQueueSize()).toBe(0);
    });

    it('does not re-queue after attempt count reaches maxRetries boundary', async () => {
      mockFetch.mockResolvedValue(errResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);
      await manager.triggerEvent('q1', 'message_sent', {});

      // Run retries to exhaustion
      await jest.advanceTimersByTimeAsync(5 * 60 * 1000);

      // Verify the retry queue stays empty after last attempt
      expect(manager.getRetryQueueSize()).toBe(0);
    });

    it('concurrent retries for different subscriptions do not collide', async () => {
      mockFetch
        .mockResolvedValueOnce(errResponse() as any)  // qA first attempt
        .mockResolvedValueOnce(errResponse() as any)  // qB first attempt
        .mockResolvedValue(okResponse() as any);       // all retries succeed

      manager.createWebhook('qA', 'http://a.test/wh', ['message_sent']);
      manager.createWebhook('qB', 'http://b.test/wh', ['message_sent']);

      await manager.triggerEvent('qA', 'message_sent', {});
      await manager.triggerEvent('qB', 'message_sent', {});

      expect(manager.getRetryQueueSize()).toBe(2);

      await jest.advanceTimersByTimeAsync(6000);

      expect(manager.getRetryQueueSize()).toBe(0);
      // 2 initial + 2 retries = 4 total
      expect(mockFetch).toHaveBeenCalledTimes(4);
    });
  });

  // -------------------------------------------------------------------------
  // scheduleRetry integration (DC shared backoff ladder)
  // -------------------------------------------------------------------------

  describe('scheduleRetry integration', () => {
    it('schedules a finite next-attempt deadline when within attempt budget', async () => {
      // First failure -> scheduleRetry must return a non-null schedule
      // (we configure maxAttempts=6 so the first 5 failures are within range).
      mockFetch.mockResolvedValue(errResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);

      await manager.triggerEvent('q1', 'message_sent', {});

      // Finite return: the failed delivery was queued for retry.
      expect(manager.getRetryQueueSize()).toBe(1);
    });

    it('drops the delivery after the 6th attempt fails — matches scheduleRetry null return', async () => {
      mockFetch.mockResolvedValue(errResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);
      await manager.triggerEvent('q1', 'message_sent', {});

      // Advance well past the full backoff ladder (1s + 2s + 4s + 8s + 16s = 31s),
      // plus the 5s sweep cadence to ensure every retry tick fires.
      await jest.advanceTimersByTimeAsync(120_000);

      // Null return on the 6th attempt drops the entry — retry queue empties
      // and the manager makes the full 1 initial + 5 retry = 6 fetch calls.
      expect(manager.getRetryQueueSize()).toBe(0);
      expect(mockFetch.mock.calls.length).toBe(6);
    });
  });

  // -------------------------------------------------------------------------
  // Timeout / AbortSignal handling
  // -------------------------------------------------------------------------

  describe('deliverWebhook timeout handling', () => {
    it('treats fetch AbortError as a failed delivery and queues for retry', async () => {
      mockFetch.mockRejectedValue(
        Object.assign(new Error('The operation was aborted'), { name: 'AbortError' }) as any
      );
      manager.createWebhook('q1', 'http://slow.example.com/wh', ['message_sent']);

      await manager.triggerEvent('q1', 'message_sent', {});

      // Should be queued for retry, not silently dropped
      expect(manager.getRetryQueueSize()).toBe(1);
    });

    it('treats TypeError (network error) as a failed delivery', async () => {
      mockFetch.mockRejectedValue(new TypeError('Failed to fetch') as any);
      manager.createWebhook('q1', 'http://unreachable.example.com/wh', ['message_sent']);

      await manager.triggerEvent('q1', 'message_sent', {});

      expect(manager.getRetryQueueSize()).toBe(1);
    });
  });

  // -------------------------------------------------------------------------
  // shutdown
  // -------------------------------------------------------------------------

  describe('shutdown', () => {
    it('stops the retry interval so no further retries fire after shutdown', async () => {
      mockFetch.mockResolvedValue(errResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);
      await manager.triggerEvent('q1', 'message_sent', {});

      manager.shutdown();

      // Advance well past the retry interval — no additional calls should happen
      await jest.advanceTimersByTimeAsync(30 * 1000);

      // Only the initial attempt was made; no retries after shutdown
      expect(mockFetch).toHaveBeenCalledTimes(1);
    });

    it('is idempotent — calling shutdown twice does not throw', () => {
      expect(() => {
        manager.shutdown();
        manager.shutdown();
      }).not.toThrow();
    });
  });

  // -------------------------------------------------------------------------
  // getRetryQueueSize
  // -------------------------------------------------------------------------

  describe('getRetryQueueSize', () => {
    it('returns 0 when no retries are pending', () => {
      expect(manager.getRetryQueueSize()).toBe(0);
    });

    it('increments on each failed delivery', async () => {
      mockFetch.mockResolvedValue(errResponse() as any);
      manager.createWebhook('q1', 'http://a.test/wh', ['message_sent']);
      manager.createWebhook('q1', 'http://b.test/wh', ['message_sent']);

      await manager.triggerEvent('q1', 'message_sent', {});
      expect(manager.getRetryQueueSize()).toBe(2);
    });
  });

  // -------------------------------------------------------------------------
  // Payload structure validation
  // -------------------------------------------------------------------------

  describe('payload structure', () => {
    it('includes all required fields in webhook body', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('my-queue', 'http://example.com/wh', ['dlq_threshold_exceeded']);

      await manager.triggerEvent('my-queue', 'dlq_threshold_exceeded', { dlq_depth: 3 });

      const body = JSON.parse((mockFetch.mock.calls[0][1] as RequestInit)?.body as string);
      expect(body).toHaveProperty('event', 'dlq_threshold_exceeded');
      expect(body).toHaveProperty('queue_name', 'my-queue');
      expect(body).toHaveProperty('timestamp');
      expect(body).toHaveProperty('data');
      expect(body.data.dlq_depth).toBe(3);
    });

    it('sends correct Content-Type and User-Agent headers', async () => {
      mockFetch.mockResolvedValue(okResponse() as any);
      manager.createWebhook('q1', 'http://example.com/wh', ['message_sent']);

      await manager.triggerEvent('q1', 'message_sent', {});

      const headers = (mockFetch.mock.calls[0][1] as RequestInit)?.headers as Record<string, string>;
      expect(headers['Content-Type']).toBe('application/json');
      expect(headers['User-Agent']).toBe('message-queue-webhook/1.0');
    });
  });
});

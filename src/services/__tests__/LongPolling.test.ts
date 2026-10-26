import { QueueInstance } from '../QueueInstance.js';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../../types/index.js';

describe('Long Polling', () => {
  let queue: QueueInstance;
  let batchedQueue: InMemoryBatchedQueue<any>;
  let config: QueueConfiguration;

  beforeEach(() => {
    config = {
      queue_name: 'test-long-poll',
      visibility_timeout_seconds: 30,
      message_retention_period_seconds: 345600,
      max_message_size_bytes: 262144,
      fifo_queue: false,
      content_based_deduplication: false,
    };
    batchedQueue = new InMemoryBatchedQueue();
    queue = new QueueInstance(config, batchedQueue);
  });

  afterEach(async () => {
    await queue.shutdown();
  });

  it('beginDrain wakes parked receives while an accepted receipt can still be acknowledged', async () => {
    await queue.sendMessage({ queue_name: 'test-long-poll', message_body: 'already accepted' });
    const [message] = (await queue.receiveMessage({ queue_name: 'test-long-poll' })).messages;
    const pending = queue.receiveMessage({ queue_name: 'test-long-poll', wait_time_seconds: 20 });
    await new Promise<void>(resolve => setImmediate(resolve));
    queue.beginDrain();
    expect(await pending).toEqual({ messages: [] });
    expect(await queue.deleteMessage({ queue_name: 'test-long-poll', receipt_handle: message.receipt_handle })).toEqual({ success: true });
  });

  it('should return immediately when messages are available', async () => {
    await queue.sendMessage({
      queue_name: 'test-long-poll',
      message_body: 'immediate message',
    });

    const startTime = Date.now();
    const result = await queue.receiveMessage({
      queue_name: 'test-long-poll',
      wait_time_seconds: 5,
    });
    const elapsedMs = Date.now() - startTime;

    expect(result.messages).toHaveLength(1);
    expect(result.messages[0].body).toBe('immediate message');
    expect(elapsedMs).toBeLessThan(500); // Should return immediately
  }, 10000);

  it('should wait and return empty array when no messages arrive', async () => {
    const startTime = Date.now();
    const result = await queue.receiveMessage({
      queue_name: 'test-long-poll',
      wait_time_seconds: 2,
    });
    const elapsedMs = Date.now() - startTime;

    expect(result.messages).toHaveLength(0);
    expect(elapsedMs).toBeGreaterThanOrEqual(1900); // Should wait ~2 seconds
    expect(elapsedMs).toBeLessThan(2500);
  });

  it('a caller that disconnects stops waiting and does not take the next message', async () => {
    const gone = new AbortController();
    const zombie = queue.receiveMessage({ queue_name: 'test-long-poll', wait_time_seconds: 20, abort_signal: gone.signal });
    const live = queue.receiveMessage({ queue_name: 'test-long-poll', wait_time_seconds: 20 });

    const startTime = Date.now();
    gone.abort();
    expect(await zombie).toEqual({ messages: [] });
    expect(Date.now() - startTime).toBeLessThan(500);

    await queue.sendMessage({ queue_name: 'test-long-poll', message_body: 'for the live consumer' });
    const result = await live;
    expect(result.messages.map((m) => m.body)).toEqual(['for the live consumer']);
    expect(queue.waitEmitter.listenerCount('message-available')).toBe(0);
  }, 10000);

  it('ignores an abort_signal that is not a real signal (a request forwarded from a peer)', async () => {
    const result = await queue.receiveMessage({ queue_name: 'test-long-poll', wait_time_seconds: 1, abort_signal: {} as AbortSignal });
    expect(result.messages).toHaveLength(0);
  }, 10000);

  it('should return immediately when message arrives during wait', async () => {
    const startTime = Date.now();

    // Start long poll
    const receivePromise = queue.receiveMessage({
      queue_name: 'test-long-poll',
      wait_time_seconds: 5,
    });

    // Send message after 1 second
    setTimeout(async () => {
      await queue.sendMessage({
        queue_name: 'test-long-poll',
        message_body: 'late arrival',
      });
    }, 1000);

    const result = await receivePromise;
    const elapsedMs = Date.now() - startTime;

    expect(result.messages).toHaveLength(1);
    expect(result.messages[0].body).toBe('late arrival');
    expect(elapsedMs).toBeGreaterThanOrEqual(900);
    expect(elapsedMs).toBeLessThan(2000); // Should return ~1s, not full 5s
  });

  it(
    'should respect 20 second max wait time',
    async () => {
      const startTime = Date.now();
      const result = await queue.receiveMessage({
        queue_name: 'test-long-poll',
        wait_time_seconds: 100, // Request 100s, should clamp to 20s
      });
      const elapsedMs = Date.now() - startTime;

      expect(result.messages).toHaveLength(0);
      // Should clamp to 20s, not 100s
      expect(elapsedMs).toBeGreaterThanOrEqual(19500);
      expect(elapsedMs).toBeLessThan(21000);
    },
    25000
  ); // Test timeout 25s to allow full 20s wait

  it('should work with wait_time_seconds = 0 (no long polling)', async () => {
    const startTime = Date.now();
    const result = await queue.receiveMessage({
      queue_name: 'test-long-poll',
      wait_time_seconds: 0,
    });
    const elapsedMs = Date.now() - startTime;

    expect(result.messages).toHaveLength(0);
    expect(elapsedMs).toBeLessThan(500); // Should return immediately
  });

  it('should wake up long poll when delayed message is promoted', async () => {
    const startTime = Date.now();

    // Start long poll
    const receivePromise = queue.receiveMessage({
      queue_name: 'test-long-poll',
      wait_time_seconds: 5,
    });

    // Send delayed message (1 second delay)
    setTimeout(async () => {
      await queue.sendMessage({
        queue_name: 'test-long-poll',
        message_body: 'delayed message',
        delay_seconds: 1,
      });
    }, 500);

    const result = await receivePromise;
    const elapsedMs = Date.now() - startTime;

    expect(result.messages).toHaveLength(1);
    expect(result.messages[0].body).toBe('delayed message');
    // Should wait ~500ms (send delay) + ~1000ms (message delay) = ~1500ms total
    expect(elapsedMs).toBeGreaterThanOrEqual(1400);
    expect(elapsedMs).toBeLessThan(3000);
  });

  it('should resolve quickly with [] when shutdown is called mid-wait', async () => {
    const startTime = Date.now();

    // Start long poll with a generous wait
    const receivePromise = queue.receiveMessage({
      queue_name: 'test-long-poll',
      wait_time_seconds: 5,
    });

    // Trigger shutdown after 200ms — well before the 5s timeout
    setTimeout(async () => {
      await queue.shutdown();
    }, 200);

    const result = await receivePromise;
    const elapsedMs = Date.now() - startTime;

    expect(result.messages).toHaveLength(0);
    // Should resolve well before the full 5s wait — shutdown wakes the listener
    expect(elapsedMs).toBeLessThan(1000);
  }, 8000);

  it('should handle multiple concurrent long polls', async () => {
    // Send 3 messages first
    await queue.sendMessage({ queue_name: 'test-long-poll', message_body: 'msg1' });
    await queue.sendMessage({ queue_name: 'test-long-poll', message_body: 'msg2' });
    await queue.sendMessage({ queue_name: 'test-long-poll', message_body: 'msg3' });

    // Start 3 concurrent long polls - they should all get messages immediately
    const [result1, result2, result3] = await Promise.all([
      queue.receiveMessage({
        queue_name: 'test-long-poll',
        wait_time_seconds: 5,
      }),
      queue.receiveMessage({
        queue_name: 'test-long-poll',
        wait_time_seconds: 5,
      }),
      queue.receiveMessage({
        queue_name: 'test-long-poll',
        wait_time_seconds: 5,
      }),
    ]);

    // All 3 should get a message
    expect(result1.messages).toHaveLength(1);
    expect(result2.messages).toHaveLength(1);
    expect(result3.messages).toHaveLength(1);

    // Collect all received message bodies
    const bodies = [
      result1.messages[0].body,
      result2.messages[0].body,
      result3.messages[0].body,
    ].sort();

    expect(bodies).toEqual(['msg1', 'msg2', 'msg3']);
  }, 10000); // 10s timeout for concurrent operations
});

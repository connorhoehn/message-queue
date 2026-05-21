// P1.2 — FIFO ordering invariants
//
// Verifies that:
//   1. 50 messages dequeued in strict FIFO (insertion) order.
//   2. Messages enqueued in groups of 10 preserve relative order within each group.
//   3. The 5-minute dedup window: two sends with the same dedup key within the
//      window result in only one delivery.
//
// All tests use QueueService with in-memory stores (no DDB / Redis).

import { QueueService } from '../services/QueueService.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

async function makeStdQueue(name = 'std-q'): Promise<QueueService> {
  const svc = new QueueService();
  await svc.createQueue({
    queue_name: name,
    configuration: {
      visibility_timeout_seconds: 30,
    },
  });
  return svc;
}

async function makeFifoQueue(name = 'fifo-q'): Promise<QueueService> {
  const svc = new QueueService();
  await svc.createQueue({
    queue_name: name,
    configuration: {
      fifo_queue: true,
      content_based_deduplication: true,
      visibility_timeout_seconds: 30,
    },
  });
  return svc;
}

/** Drain up to maxMessages from a queue, returning body strings in order. */
async function drainAll(
  svc: QueueService,
  queueName: string,
  maxMessages: number,
): Promise<string[]> {
  const bodies: string[] = [];
  while (bodies.length < maxMessages) {
    const { messages } = await svc.receiveMessage({
      queue_name: queueName,
      max_number_of_messages: 10,
    });
    if (messages.length === 0) break;
    for (const msg of messages) {
      bodies.push(msg.body);
      await svc.deleteMessage({ queue_name: queueName, receipt_handle: msg.receipt_handle });
    }
  }
  return bodies;
}

// ---------------------------------------------------------------------------
// Test 1: strict FIFO ordering over 50 messages (standard queue)
// ---------------------------------------------------------------------------

describe('FIFO ordering — 50-message strict sequence (standard queue)', () => {
  it('dequeues messages in insertion order', async () => {
    const svc = await makeStdQueue('fifo-50');

    const payloads: string[] = [];
    for (let i = 1; i <= 50; i++) {
      const body = `msg-${i}`;
      payloads.push(body);
      await svc.sendMessage({ queue_name: 'fifo-50', message_body: body });
    }

    const received = await drainAll(svc, 'fifo-50', 50);

    expect(received).toHaveLength(50);
    expect(received).toEqual(payloads);
  });
});

// ---------------------------------------------------------------------------
// Test 2: group relative ordering
// ---------------------------------------------------------------------------

describe('FIFO ordering — relative ordering within groups of 10', () => {
  it('preserves per-group insertion order when sent in 5 groups of 10', async () => {
    const svc = await makeStdQueue('group-order-q');

    const sent: string[] = [];
    for (let g = 0; g < 5; g++) {
      for (let i = 0; i < 10; i++) {
        const body = `g${g}-i${i}`;
        sent.push(body);
        await svc.sendMessage({ queue_name: 'group-order-q', message_body: body });
      }
    }

    const received = await drainAll(svc, 'group-order-q', 50);
    expect(received).toHaveLength(50);

    // Verify that for each group, the sub-sequence received matches the
    // sub-sequence sent (relative ordering preserved).
    for (let g = 0; g < 5; g++) {
      const sentGroup = sent.filter((b) => b.startsWith(`g${g}-`));
      const recvGroup = received.filter((b) => b.startsWith(`g${g}-`));
      expect(recvGroup).toEqual(sentGroup);
    }
  });
});

// ---------------------------------------------------------------------------
// Test 3: FIFO dedup window
// ---------------------------------------------------------------------------

describe('FIFO dedup window — same dedup key within window delivers once', () => {
  it('deduplicates two messages with the same dedup key', async () => {
    const svc = await makeFifoQueue('dedup-q');

    // First send succeeds.
    await svc.sendMessage({
      queue_name: 'dedup-q',
      message_body: 'first',
      message_group_id: 'grp-a',
      message_deduplication_id: 'dedup-key-1',
    });

    // Second send with the same dedup key should throw DuplicateMessage (within the 5-minute window).
    await expect(
      svc.sendMessage({
        queue_name: 'dedup-q',
        message_body: 'duplicate',
        message_group_id: 'grp-a',
        message_deduplication_id: 'dedup-key-1',
      }),
    ).rejects.toThrow('DuplicateMessage');

    // Only one message should be receivable.
    const { messages } = await svc.receiveMessage({ queue_name: 'dedup-q' });
    expect(messages).toHaveLength(1);
    expect(messages[0].body).toBe('first');
  });

  it('allows two messages with different dedup keys', async () => {
    const svc = await makeFifoQueue('dedup-diff-q');

    await svc.sendMessage({
      queue_name: 'dedup-diff-q',
      message_body: 'alpha',
      message_group_id: 'grp-b',
      message_deduplication_id: 'key-alpha',
    });

    await svc.sendMessage({
      queue_name: 'dedup-diff-q',
      message_body: 'beta',
      message_group_id: 'grp-b',
      message_deduplication_id: 'key-beta',
    });

    const first = await svc.receiveMessage({ queue_name: 'dedup-diff-q' });
    expect(first.messages).toHaveLength(1);
    expect(first.messages[0].body).toBe('alpha');

    await svc.deleteMessage({
      queue_name: 'dedup-diff-q',
      receipt_handle: first.messages[0].receipt_handle,
    });

    // FIFO: grp-b lock is now released; next receive should return beta.
    const second = await svc.receiveMessage({ queue_name: 'dedup-diff-q' });
    expect(second.messages).toHaveLength(1);
    expect(second.messages[0].body).toBe('beta');
  });
});

// ---------------------------------------------------------------------------
// Test 4: content-based deduplication
// ---------------------------------------------------------------------------

describe('FIFO dedup — content_based_deduplication computes key from body', () => {
  it('deduplicates identical bodies when content_based_deduplication is true', async () => {
    const svc = await makeFifoQueue('cbd-q');

    await svc.sendMessage({
      queue_name: 'cbd-q',
      message_body: '{"event":"click"}',
      message_group_id: 'grp',
    });

    // Same body → same MD5 dedup key → DuplicateMessage.
    await expect(
      svc.sendMessage({
        queue_name: 'cbd-q',
        message_body: '{"event":"click"}',
        message_group_id: 'grp',
      }),
    ).rejects.toThrow('DuplicateMessage');

    // Different body → different MD5 → allowed.
    await expect(
      svc.sendMessage({
        queue_name: 'cbd-q',
        message_body: '{"event":"hover"}',
        message_group_id: 'grp',
      }),
    ).resolves.toBeDefined();
  });
});

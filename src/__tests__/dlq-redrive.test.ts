// P1.3 — DLQ redrive integration tests
//
// Covers:
//   1. A message sent to a queue with max_receive_count=1 ends up in the DLQ
//      after the visibility timeout expires and the message is received a
//      second time.
//   2. Redrive moves the message from the DLQ back to a target queue and the
//      message is receivable again from the target.
//   3. max_messages on redrive is honoured: redrive 1 of 3 DLQ messages.
//   4. DLQ depth reflects messages added and removed.
//
// All stores are in-memory; no DDB / Redis required.

import { QueueService } from '../services/QueueService.js';

// ---------------------------------------------------------------------------
// Shared setup helper
// ---------------------------------------------------------------------------

interface DlqRig {
  svc: QueueService;
  sourceQueue: string;
  dlqQueue: string;
  targetQueue: string;
}

async function makeRig(opts: {
  sourceQueue?: string;
  dlqQueue?: string;
  targetQueue?: string;
  maxReceiveCount?: number;
} = {}): Promise<DlqRig> {
  const sourceQueue = opts.sourceQueue ?? 'src-q';
  const dlqQueue = opts.dlqQueue ?? 'dlq-q';
  const targetQueue = opts.targetQueue ?? 'target-q';
  const maxReceiveCount = opts.maxReceiveCount ?? 1;

  const svc = new QueueService();

  // DLQ and target must exist before the source queue's DLQ callback fires.
  await svc.createQueue({ queue_name: dlqQueue, configuration: {} });
  await svc.createQueue({ queue_name: targetQueue, configuration: {} });

  await svc.createQueue({
    queue_name: sourceQueue,
    configuration: {
      // Zero-second visibility so messages become available again instantly
      // without needing real sleep between attempts.
      visibility_timeout_seconds: 0,
      redrive_policy: {
        dead_letter_target_arn: `arn:message-queue:queue:${dlqQueue}`,
        max_receive_count: maxReceiveCount,
      },
    },
  });

  return { svc, sourceQueue, dlqQueue, targetQueue };
}

/**
 * Drive a message into the DLQ by receiving it maxReceiveCount+1 times.
 * Between attempts we wait for the 0-second visibility to expire (~1.2s for
 * the periodic sweep to run) by polling instead of sleeping.
 */
async function driveIntoDlq(
  svc: QueueService,
  queueName: string,
  maxReceiveCount: number,
): Promise<void> {
  for (let attempt = 0; attempt <= maxReceiveCount; attempt++) {
    // Wait until the queue is non-empty (covers 0-second visibility expiry).
    let msgs: Awaited<ReturnType<typeof svc.receiveMessage>>['messages'] = [];
    const deadline = Date.now() + 3000;
    while (msgs.length === 0 && Date.now() < deadline) {
      const r = await svc.receiveMessage({ queue_name: queueName });
      msgs = r.messages;
      if (msgs.length === 0) {
        await new Promise((res) => setTimeout(res, 100));
      }
    }
    // On the last attempt the message is routed to DLQ and is no longer in
    // the main queue — the receive legitimately returns empty. That's fine;
    // we just stop here.
    if (msgs.length === 0) break;
    // Don't delete — let the visibility timeout expire so the next attempt sees it.
  }
  // Give the async DLQ callback a tick to complete.
  await new Promise((res) => setTimeout(res, 100));
}

// ---------------------------------------------------------------------------
// Test 1: message appears in DLQ after exceeding max_receive_count
// ---------------------------------------------------------------------------

describe('DLQ redrive — message routed to DLQ after exceeding max_receive_count', () => {
  it('moves a message to the DLQ when max_receive_count=1 is exceeded', async () => {
    const { svc, sourceQueue, dlqQueue } = await makeRig({ maxReceiveCount: 1 });

    await svc.sendMessage({ queue_name: sourceQueue, message_body: 'poison-pill' });
    await driveIntoDlq(svc, sourceQueue, 1);

    // Source queue should now be empty.
    const srcCheck = await svc.receiveMessage({ queue_name: sourceQueue });
    expect(srcCheck.messages).toHaveLength(0);

    // DLQ should have one entry.
    const dlqInstance = svc.getQueue(dlqQueue);
    expect(dlqInstance).toBeDefined();

    const dlqDepth = await dlqInstance!.getDLQDepth();
    // The QueueService dlq callback enqueues into the DLQ queue directly
    // (main batchedQueue), not into the InMemoryDeadLetterQueue on the
    // source. Check either the batchedQueue depth or the DlqStore.
    const dlqMsg = await svc.receiveMessage({ queue_name: dlqQueue });
    expect(dlqMsg.messages.length).toBeGreaterThanOrEqual(1);
    expect(dlqMsg.messages[0].body).toBe('poison-pill');
  });
});

// ---------------------------------------------------------------------------
// Test 2: redrive moves the message back and it is receivable from target
// ---------------------------------------------------------------------------

describe('DLQ redrive — message is receivable from target queue after redrive', () => {
  it('redrives a DLQ message to the target queue', async () => {
    const { svc, sourceQueue, dlqQueue, targetQueue } = await makeRig({ maxReceiveCount: 1 });

    await svc.sendMessage({ queue_name: sourceQueue, message_body: 'to-redrive' });
    await driveIntoDlq(svc, sourceQueue, 1);

    // Verify it landed in the DLQ.
    const dlqDepthBefore = await svc.receiveMessage({ queue_name: dlqQueue });
    expect(dlqDepthBefore.messages.length).toBeGreaterThanOrEqual(1);
    // Return the message so redrive can pick it up.
    await svc.changeMessageVisibility({
      queue_name: dlqQueue,
      receipt_handle: dlqDepthBefore.messages[0].receipt_handle,
      visibility_timeout: 0,
    });

    // Give visibility change time to take effect.
    await new Promise((res) => setTimeout(res, 200));

    // Redrive from DLQ to target.
    const result = await svc.redriveMessages({
      source_queue_name: dlqQueue,
      target_queue_name: targetQueue,
    });
    expect(result.messages_redriven).toBeGreaterThanOrEqual(1);

    // The message should now be receivable from the target queue.
    const targetMsg = await svc.receiveMessage({ queue_name: targetQueue });
    expect(targetMsg.messages).toHaveLength(1);
    expect(targetMsg.messages[0].body).toBe('to-redrive');
  });
});

// ---------------------------------------------------------------------------
// Test 3: max_messages limit on redrive
// ---------------------------------------------------------------------------

describe('DLQ redrive — max_messages limits how many messages are redriven', () => {
  it('redrives exactly 1 of 3 DLQ messages when max_messages=1', async () => {
    const { svc, dlqQueue, targetQueue } = await makeRig();

    // Populate the DLQ directly by sending 3 messages straight to it.
    for (let i = 1; i <= 3; i++) {
      await svc.sendMessage({ queue_name: dlqQueue, message_body: `dlq-msg-${i}` });
    }

    const result = await svc.redriveMessages({
      source_queue_name: dlqQueue,
      target_queue_name: targetQueue,
      max_messages: 1,
    });

    expect(result.messages_redriven).toBe(1);

    // Only 1 message should appear in the target.
    const targetReceive = await svc.receiveMessage({
      queue_name: targetQueue,
      max_number_of_messages: 10,
    });
    expect(targetReceive.messages).toHaveLength(1);

    // 2 messages should remain in the DLQ.
    const dlqRemaining = await svc.receiveMessage({
      queue_name: dlqQueue,
      max_number_of_messages: 10,
    });
    expect(dlqRemaining.messages).toHaveLength(2);
  });
});

// ---------------------------------------------------------------------------
// Test 4: DLQ depth tracking via getQueueAttributes
// ---------------------------------------------------------------------------

describe('DLQ redrive — queue depth reflects DLQ state', () => {
  it('DLQ depth increases after a message is routed and decreases after redrive', async () => {
    const { svc, sourceQueue, dlqQueue, targetQueue } = await makeRig({ maxReceiveCount: 1 });

    await svc.sendMessage({ queue_name: sourceQueue, message_body: 'depth-check' });
    await driveIntoDlq(svc, sourceQueue, 1);

    // DLQ should have depth >= 1.
    const attrsBefore = await svc.getQueueAttributes({ queue_name: dlqQueue });
    const depthBefore = parseInt(attrsBefore.attributes.ApproximateNumberOfMessages ?? '0', 10);
    expect(depthBefore).toBeGreaterThanOrEqual(1);

    // Redrive all from DLQ to target.
    await svc.redriveMessages({
      source_queue_name: dlqQueue,
      target_queue_name: targetQueue,
    });

    // DLQ should now be empty.
    const attrsAfter = await svc.getQueueAttributes({ queue_name: dlqQueue });
    const depthAfter = parseInt(attrsAfter.attributes.ApproximateNumberOfMessages ?? '0', 10);
    expect(depthAfter).toBe(0);
  });
});

// ---------------------------------------------------------------------------
// Test 5: error path — source queue does not exist
// ---------------------------------------------------------------------------

describe('DLQ redrive — source queue must exist', () => {
  it('rejects when source_queue_name is unknown', async () => {
    const { svc, targetQueue } = await makeRig();

    await expect(
      svc.redriveMessages({
        source_queue_name: 'no-such-source-queue',
        target_queue_name: targetQueue,
      }),
    ).rejects.toThrow(/Queue no-such-source-queue does not exist/);
  });
});

// ---------------------------------------------------------------------------
// Test 6: error path — target queue does not exist
// ---------------------------------------------------------------------------

describe('DLQ redrive — target queue must exist', () => {
  it('rejects when target_queue_name is unknown', async () => {
    const { svc, dlqQueue } = await makeRig();

    await expect(
      svc.redriveMessages({
        source_queue_name: dlqQueue,
        target_queue_name: 'no-such-target-queue',
      }),
    ).rejects.toThrow(/Queue no-such-target-queue does not exist/);
  });
});

// ---------------------------------------------------------------------------
// Test 7: idempotency_key replay returns cached response
// ---------------------------------------------------------------------------

describe('DLQ redrive — idempotency_key returns cached response on replay', () => {
  it('second redrive with same idempotency_key returns cached:true and does not redrive again', async () => {
    const { svc, dlqQueue, targetQueue } = await makeRig();

    // Populate DLQ with 2 messages.
    await svc.sendMessage({ queue_name: dlqQueue, message_body: 'dlq-1' });
    await svc.sendMessage({ queue_name: dlqQueue, message_body: 'dlq-2' });

    const idempotencyKey = 'redrive-key-abc';

    // First call: drains both, writes audit row, returns cached:false.
    const first = await svc.redriveMessages({
      source_queue_name: dlqQueue,
      target_queue_name: targetQueue,
      idempotency_key: idempotencyKey,
    });
    expect(first.cached).toBe(false);
    expect(first.messages_redriven).toBe(2);
    expect(first.audit_id).toBeDefined();

    // Re-fill the DLQ with a third message to prove the cached path does
    // NOT actually drain anything.
    await svc.sendMessage({ queue_name: dlqQueue, message_body: 'dlq-3' });

    // Second call with same key: cached replay.
    const second = await svc.redriveMessages({
      source_queue_name: dlqQueue,
      target_queue_name: targetQueue,
      idempotency_key: idempotencyKey,
    });
    expect(second.cached).toBe(true);
    expect(second.audit_id).toBe(first.audit_id);
    expect(second.messages_redriven).toBe(first.messages_redriven);

    // Target queue should still hold only the original 2 messages, not 3.
    const targetReceive = await svc.receiveMessage({
      queue_name: targetQueue,
      max_number_of_messages: 10,
    });
    expect(targetReceive.messages).toHaveLength(2);
  });
});

// ---------------------------------------------------------------------------
// Test 8: min_age_seconds filter skips young messages
// ---------------------------------------------------------------------------

describe('DLQ redrive — min_age_seconds filter skips young messages', () => {
  it('redrives zero messages when all DLQ entries are younger than min_age_seconds', async () => {
    const { svc, dlqQueue, targetQueue } = await makeRig();

    // Send a message that is effectively "just sent".
    await svc.sendMessage({ queue_name: dlqQueue, message_body: 'young-msg' });

    const result = await svc.redriveMessages({
      source_queue_name: dlqQueue,
      target_queue_name: targetQueue,
      min_age_seconds: 60,
    });

    expect(result.messages_redriven).toBe(0);

    // Target should be empty — nothing was redriven.
    const targetReceive = await svc.receiveMessage({
      queue_name: targetQueue,
      max_number_of_messages: 10,
    });
    expect(targetReceive.messages).toHaveLength(0);
  });
});

// DLQ redrive rate-limit integration tests.
//
// Covers `redriveMessages.max_messages`:
//   - happy path: cap is respected (send 100, request 20, expect 20)
//   - max_messages=0 is a no-op (zero redriven, queue unchanged)
//   - max_messages > queue size stops cleanly at queue size (no over-read)

import { QueueService } from '../../src/services/QueueService.js';

describe('DLQ redrive — max_messages enforcement', () => {
  let queueService: QueueService;
  const sourceQueue = 'redrive-rate-source';
  const targetQueue = 'redrive-rate-target';

  beforeEach(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: sourceQueue,
      configuration: {},
    });
    await queueService.createQueue({
      queue_name: targetQueue,
      configuration: {},
    });
  });

  afterEach(async () => {
    await queueService.deleteQueue({ queue_name: sourceQueue });
    await queueService.deleteQueue({ queue_name: targetQueue });
  });

  async function approxQueueDepth(name: string): Promise<number> {
    const attrs = await queueService.getQueueAttributes({ queue_name: name });
    const pending = parseInt(
      attrs.attributes.ApproximateNumberOfMessages || '0',
      10,
    );
    const inflight = parseInt(
      attrs.attributes.ApproximateNumberOfMessagesNotVisible || '0',
      10,
    );
    return pending + inflight;
  }

  async function seed(queue: string, count: number): Promise<void> {
    for (let i = 0; i < count; i++) {
      await queueService.sendMessage({
        queue_name: queue,
        message_body: `msg-${i}`,
      });
    }
  }

  it('redrives exactly max_messages when source has more messages than the cap', async () => {
    await seed(sourceQueue, 100);
    expect(await approxQueueDepth(sourceQueue)).toBe(100);

    const resp = await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 20,
    });

    expect(resp.messages_redriven).toBe(20);
    expect(await approxQueueDepth(sourceQueue)).toBe(80);
    expect(await approxQueueDepth(targetQueue)).toBe(20);
  });

  it('redrives nothing when max_messages is 0', async () => {
    await seed(sourceQueue, 5);

    const resp = await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 0,
    });

    expect(resp.messages_redriven).toBe(0);
    expect(await approxQueueDepth(sourceQueue)).toBe(5);
    expect(await approxQueueDepth(targetQueue)).toBe(0);
  });

  it('stops cleanly at queue size when max_messages exceeds available messages', async () => {
    await seed(sourceQueue, 7);

    const resp = await queueService.redriveMessages({
      source_queue_name: sourceQueue,
      target_queue_name: targetQueue,
      max_messages: 100,
    });

    expect(resp.messages_redriven).toBe(7);
    expect(await approxQueueDepth(sourceQueue)).toBe(0);
    expect(await approxQueueDepth(targetQueue)).toBe(7);
  });
});

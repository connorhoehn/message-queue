// Demonstrate: ONE producer pushes to a queue, TWO consumer groups
// each receive every message with INDEPENDENT offset cursors.
// This is the "MQ becomes load-bearing" scenario — the moment a second
// consumer needs its own cursor MQ is irreplaceable by a simple Redis
// pub/sub channel.
//
// Terminology used in comments:
//   shadow queue  — per-group in-memory BatchedQueue that QueueInstance
//                   maintains; fan-out copies each published message into
//                   every registered group's shadow queue at send time.
//   offset cursor — the durable committed-offset record in
//                   ConsumerOffsetStore keyed by (groupId, partition).

import { QueueService } from '../../src/services/QueueService.js';
import { ConsumerGroupManager } from '../../src/services/ConsumerGroupManager.js';
import { InMemoryConsumerOffsetStore } from '../../src/storage/InMemoryConsumerOffsetStore.js';

const QUEUE_NAME = 'activity.recorded.demo';

// QueueService delegates consumer-group state to the module-level
// consumerGroupManager singleton, so each test needs unique group IDs to
// prevent offset state from bleeding between test runs.
function makeGroupNames(tag: string) {
  const suffix = `${tag}-${Date.now()}-${Math.random().toString(36).slice(2)}`;
  return {
    groupA: `platform-api-group-${suffix}`,
    groupB: `orgiq-analytics-group-${suffix}`,
  };
}

describe('Two consumer groups on same queue — independent offset fan-out', () => {
  let queueService: QueueService;

  beforeEach(async () => {
    queueService = new QueueService();
    await queueService.createQueue({
      queue_name: QUEUE_NAME,
      configuration: { visibility_timeout_seconds: 30 },
    });
  });

  afterEach(async () => {
    await queueService.shutdown(2000);
  });

  it('both groups receive every message; offsets are independent', async () => {
    const N = 5;
    const { groupA, groupB } = makeGroupNames('fanout');

    // 1. Register both consumer groups BEFORE sending so the shadow queues
    //    exist and fan-out captures every message from the first publish.
    await queueService.joinConsumerGroup(groupA, 'consumer-a-1', 'range', QUEUE_NAME);
    await queueService.joinConsumerGroup(groupB, 'consumer-b-1', 'range', QUEUE_NAME);

    // 2. Producer sends N messages.
    for (let i = 0; i < N; i++) {
      await queueService.sendMessage({
        queue_name: QUEUE_NAME,
        message_body: JSON.stringify({ seq: i, event: 'activity.recorded' }),
      });
    }

    // 3. Group A drains its shadow queue and commits offsets.
    const receivedByA: string[] = [];
    for (let i = 0; i < N; i++) {
      const res = await queueService.receiveMessage({
        queue_name: QUEUE_NAME,
        max_number_of_messages: 1,
        consumer_group_id: groupA,
      });
      expect(res.messages).toHaveLength(1);
      receivedByA.push(res.messages[0].body);
      // Commit offset after each message (simulates at-least-once processing).
      await queueService.commitConsumerGroupOffset(groupA, 0, i + 1);
    }

    // 4. Group B drains its shadow queue INDEPENDENTLY.
    const receivedByB: string[] = [];
    for (let i = 0; i < N; i++) {
      const res = await queueService.receiveMessage({
        queue_name: QUEUE_NAME,
        max_number_of_messages: 1,
        consumer_group_id: groupB,
      });
      expect(res.messages).toHaveLength(1);
      receivedByB.push(res.messages[0].body);
      await queueService.commitConsumerGroupOffset(groupB, 0, i + 1);
    }

    // 5. Every message was delivered to BOTH groups.
    expect(receivedByA).toHaveLength(N);
    expect(receivedByB).toHaveLength(N);

    // 6. Group cursors are independent — A advanced to N, B advanced to N.
    const offsetA = await queueService.fetchConsumerGroupOffset(groupA, 0);
    const offsetB = await queueService.fetchConsumerGroupOffset(groupB, 0);
    expect(offsetA).toBe(N);
    expect(offsetB).toBe(N);

    // 7. Content is identical — same messages, different cursors.
    expect(receivedByA).toEqual(receivedByB);
  });

  it('consumer group failure does not block sibling group progress', async () => {
    const { groupA, groupB } = makeGroupNames('crash');

    // Group A and B both registered; Group A "crashes" (never consumes).
    await queueService.joinConsumerGroup(groupA, 'consumer-a-crash', 'range', QUEUE_NAME);
    await queueService.joinConsumerGroup(groupB, 'consumer-b-healthy', 'range', QUEUE_NAME);

    const N = 3;
    for (let i = 0; i < N; i++) {
      await queueService.sendMessage({
        queue_name: QUEUE_NAME,
        message_body: `msg-${i}`,
      });
    }

    // Group A never calls receiveMessage — simulates a crashed consumer.
    // Group B still drains fully and advances its cursor independently.
    const receivedByB: string[] = [];
    for (let i = 0; i < N; i++) {
      const res = await queueService.receiveMessage({
        queue_name: QUEUE_NAME,
        max_number_of_messages: 1,
        consumer_group_id: groupB,
      });
      expect(res.messages).toHaveLength(1);
      receivedByB.push(res.messages[0].body);
      await queueService.commitConsumerGroupOffset(groupB, 0, i + 1);
    }

    // Group B consumed all N messages without waiting for Group A.
    expect(receivedByB).toHaveLength(N);

    // Group A offset is still 0 — it never progressed.
    const offsetA = await queueService.fetchConsumerGroupOffset(groupA, 0);
    const offsetB = await queueService.fetchConsumerGroupOffset(groupB, 0);
    expect(offsetA).toBe(0);
    expect(offsetB).toBe(N);
  });

  it('rejoining group resumes from last committed offset', async () => {
    // Use a dedicated ConsumerGroupManager with an explicit offset store so we
    // can verify persistence semantics without the module-level singleton.
    const offsetStore = new InMemoryConsumerOffsetStore();
    const localManager = new ConsumerGroupManager({ consumerOffsets: offsetStore });

    // Use stable names here — localManager is fully isolated from the singleton.
    const GROUP_A = 'platform-api-group';
    const GROUP_B = 'orgiq-analytics-group';
    const PARTITION = 0;

    // Simulate: group committed offset 7 before the "crash".
    await localManager.commitOffset(GROUP_A, PARTITION, 7);

    // Consumer "rejoins" — fetches the committed offset to resume.
    const resumeOffset = await localManager.fetchOffset(GROUP_A, PARTITION);
    expect(resumeOffset).toBe(7);

    // After processing more messages, commit a higher offset.
    await localManager.commitOffset(GROUP_A, PARTITION, 12);
    const nextOffset = await localManager.fetchOffset(GROUP_A, PARTITION);
    expect(nextOffset).toBe(12);

    // A second group on the same partition is unaffected.
    const groupBOffset = await localManager.fetchOffset(GROUP_B, PARTITION);
    expect(groupBOffset).toBe(0); // default — never committed

    await localManager.shutdown();
  });
});

import { ConsumerGroupManager } from '../ConsumerGroupManager.js';

// Session-timeout behaviour, exercised with millisecond timings.
//
// The production defaults (30s timeout / 5s sweep) made this suite take
// ~3.5 minutes AND left it racy: the test woke up at exactly timeout +
// one sweep interval, the same instant the sweep's async eviction was
// still in flight, so it failed under any CPU pressure. Shrinking the
// timings via constructor options and polling for the expected state
// (instead of sleeping a fixed amount) removes both problems.
const SESSION_TIMEOUT_MS = 300;
const SWEEP_INTERVAL_MS = 50;
const HEARTBEAT_EVERY_MS = 100;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(check: () => boolean, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (check()) return;
    await sleep(20);
  }
  if (!check()) throw new Error(`condition not met within ${timeoutMs}ms`);
}

describe('Consumer Group Session Timeout', () => {
  let manager: ConsumerGroupManager;
  let heartbeatInterval: ReturnType<typeof setInterval> | undefined;

  beforeEach(() => {
    manager = new ConsumerGroupManager({
      sessionTimeoutMs: SESSION_TIMEOUT_MS,
      sessionSweepIntervalMs: SWEEP_INTERVAL_MS,
    });
  });

  afterEach(async () => {
    if (heartbeatInterval) clearInterval(heartbeatInterval);
    heartbeatInterval = undefined;
    await manager.shutdown();
  });

  it('should detect and evict consumer that stops heartbeating', async () => {
    const groupId = 'test-group-timeout';
    const consumer1 = 'consumer-1';
    const consumer2 = 'consumer-2';

    await manager.joinGroup(groupId, consumer1, 'range');
    await manager.joinGroup(groupId, consumer2, 'range');

    let info = manager.getGroupInfo(groupId);
    expect(info.consumers).toHaveLength(2);
    expect(info.consumers).toContain(consumer1);
    expect(info.consumers).toContain(consumer2);

    // Consumer1 keeps heartbeating, consumer2 stops
    heartbeatInterval = setInterval(() => {
      void manager.heartbeat(groupId, consumer1);
    }, HEARTBEAT_EVERY_MS);

    await waitFor(() => manager.getGroupInfo(groupId).consumers.length === 1);

    info = manager.getGroupInfo(groupId);
    expect(info.consumers).toContain(consumer1);
    expect(info.consumers).not.toContain(consumer2);
  });

  it('should reassign partitions after consumer timeout', async () => {
    const groupId = 'test-group-rebalance';
    const consumer1 = 'consumer-1';
    const consumer2 = 'consumer-2';

    const assignment1 = await manager.joinGroup(groupId, consumer1, 'range');
    const assignment2 = await manager.joinGroup(groupId, consumer2, 'range');

    expect(assignment1[0].partitions.length).toBeGreaterThan(0);
    expect(assignment2[0].partitions.length).toBeGreaterThan(0);

    const initialPartitions1 = manager.getAssignment(groupId, consumer1);
    const initialPartitions2 = manager.getAssignment(groupId, consumer2);

    heartbeatInterval = setInterval(() => {
      void manager.heartbeat(groupId, consumer1);
    }, HEARTBEAT_EVERY_MS);

    // Consumer2 stops heartbeating → evicted → consumer1 absorbs its partitions.
    await waitFor(
      () =>
        manager.getAssignment(groupId, consumer1).length ===
        initialPartitions1.length + initialPartitions2.length,
    );

    const finalPartitions1 = manager.getAssignment(groupId, consumer1);
    expect(finalPartitions1.length).toBeGreaterThan(initialPartitions1.length);
    expect(finalPartitions1.length).toBe(initialPartitions1.length + initialPartitions2.length);
  });

  it('should keep consumer alive with regular heartbeats', async () => {
    const groupId = 'test-group-alive';
    const consumer1 = 'consumer-1';

    await manager.joinGroup(groupId, consumer1, 'range');

    // Heartbeat well inside the session window, for several windows' worth.
    const rounds = Math.ceil((SESSION_TIMEOUT_MS * 3) / HEARTBEAT_EVERY_MS);
    for (let i = 0; i < rounds; i++) {
      await sleep(HEARTBEAT_EVERY_MS);
      await manager.heartbeat(groupId, consumer1);
    }

    const info = manager.getGroupInfo(groupId);
    expect(info.consumers).toHaveLength(1);
    expect(info.consumers).toContain(consumer1);
  });

  it('should handle multiple groups independently', async () => {
    const group1 = 'group-1';
    const group2 = 'group-2';
    const consumer1 = 'consumer-1';
    const consumer2 = 'consumer-2';

    await manager.joinGroup(group1, consumer1, 'range');
    await manager.joinGroup(group2, consumer2, 'range');

    heartbeatInterval = setInterval(() => {
      void manager.heartbeat(group1, consumer1);
    }, HEARTBEAT_EVERY_MS);

    await waitFor(() => !manager.getGroupInfo(group2).consumers.includes(consumer2));

    expect(manager.getGroupInfo(group1).consumers).toContain(consumer1);
    expect(manager.getGroupInfo(group2).consumers).not.toContain(consumer2);
  });
});

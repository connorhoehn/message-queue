import { DeliveryQueueOperations } from '../../src/services/DeliveryQueueOperations.js';
import { DdbDeliveryStore } from '../../src/storage/delivery/DdbDeliveryStore.js';
import { FakeDynamo } from '../helpers/fake-dynamo.js';

describe('delivery v2 store', () => {
  const realNow = Date.now;
  let now: number;
  let db: FakeDynamo;
  let store: DdbDeliveryStore;
  let operations: DeliveryQueueOperations;
  beforeEach(() => {
    now = 1_800_000_000_000;
    Date.now = () => now;
    db = new FakeDynamo();
    store = new DdbDeliveryStore({ client: db.client, tableName: 'mq', now: () => now });
    operations = new DeliveryQueueOperations(store);
  });
  afterEach(() => {
    operations.shutdown();
    Date.now = realNow;
  });
  const bodies = (page: { messages: Array<{ body: string }> }) => page.messages.map((m) => m.body);
  const redrive = {
    visibility_timeout_seconds: 1,
    redrive_policy: { dead_letter_target_arn: 'arn:message-queue:queue:dlq', max_receive_count: 1 },
  };

  test('a missing dead-letter target keeps its message but not the queue', async () => {
    const { queue: dlq } = await store.ensureQueue('dlq');
    const { queue } = await store.ensureQueue('q', redrive);
    await store.enqueue(queue, { body: 'poison' });
    await store.receive(queue);
    now += 1001;
    await store.deleteQueue(dlq);
    await store.enqueue(queue, { body: 'fresh' });
    expect(bodies(await store.receive(queue, { maxMessages: 10 }))).toEqual(['fresh']);
    expect((await store.inspect(queue)).ready).toBe(1);
    const { queue: replacement } = await store.ensureQueue('dlq');
    await store.receive(queue);
    expect(bodies(await store.receive(replacement))).toEqual(['poison']);
  });

  test('a failure part-way returns what is already leased and resumes at the failed row', async () => {
    const { queue } = await store.ensureQueue('q');
    for (const body of ['1', '2', '3']) await store.enqueue(queue, { body });
    let claims = 0;
    db.before = (name) => {
      if (name === 'TransactWriteCommand' && ++claims === 2) throw new Error('store down');
    };
    const page = await store.receive(queue, { maxMessages: 10 });
    expect(bodies(page)).toEqual(['1']);
    expect(bodies(await store.receive(queue, { maxMessages: 10, cursor: page.cursor }))).toEqual(['2', '3']);
    db.before = () => {
      throw new Error('store down');
    };
    await expect(store.receive(queue)).rejects.toThrow('store down');
  });

  async function send(count: number) {
    for (let i = 0; i < count; i++) await operations.sendMessage({ queue_name: 'q', message_body: 'm' });
  }

  test('an expired lease is redelivered under a sustained backlog', async () => {
    await operations.ensureQueue({ queue_name: 'q', configuration: {} });
    await send(100);
    const receive = async () =>
      (await operations.receiveMessage({ queue_name: 'q', max_number_of_messages: 10, visibility_timeout: 1 })).messages;
    const lost = new Set((await receive()).map((m) => m.message_id));
    now += 2000;
    const seen = new Set<string>();
    for (let round = 0; round < 5; round++) {
      await send(10);
      for (const m of await receive()) {
        seen.add(m.message_id);
        await operations.deleteMessage({ queue_name: 'q', receipt_handle: m.receipt_handle });
      }
    }
    expect([...lost].every((id) => seen.has(id))).toBe(true);
  });

  test('a large leased prefix whose leases keep ending does not hide later messages', async () => {
    store = new DdbDeliveryStore({ client: db.client, tableName: 'mq', now: () => now, pageSize: 1 });
    operations = new DeliveryQueueOperations(store);
    await operations.ensureQueue({ queue_name: 'q', configuration: {} });
    await send(40);
    const { name } = (await store.getQueue('q'))!;
    // Heartbeats: every row stays leased, always about to end.
    const heartbeat = () => {
      for (const row of db.rows.values())
        if (row.sk.startsWith('d#') && (row.sequence as number) <= 40) row.leaseUntil = now + 1;
    };
    await operations.sendMessage({ queue_name: name, message_body: 'last' });
    const got: string[] = [];
    for (let i = 0; i < 4; i++) {
      now += 10;
      heartbeat();
      got.push(...bodies(await operations.receiveMessage({ queue_name: 'q' })));
    }
    expect(got).toEqual(['last']);
  });

  test('the original receipt still acknowledges after the timeout was extended', async () => {
    const { queue } = await store.ensureQueue('q');
    await store.enqueue(queue, { body: 'work' });
    const [message] = (await store.receive(queue, { visibilitySeconds: 30 })).messages;
    const extended = await store.renew(queue, message!.receipt_handle, 60);
    expect(extended).toBeTruthy();
    now += 40_000;
    expect((await store.receive(queue)).messages).toEqual([]);
    expect(await store.acknowledge(queue, message!.receipt_handle)).toBe(true);
    expect((await store.inspect(queue)).ready).toBe(0);
  });

  test('a late acknowledgement counts on a standard queue until the message is received again', async () => {
    const { queue } = await store.ensureQueue('q', { visibility_timeout_seconds: 1 });
    await store.enqueue(queue, { body: 'slow' });
    await store.enqueue(queue, { body: 'taken over' });
    const [slow, taken] = (await store.receive(queue, { maxMessages: 2 })).messages;
    now += 2000;
    expect(await store.acknowledge(queue, slow!.receipt_handle)).toBe(true);
    expect(bodies(await store.receive(queue))).toEqual(['taken over']);
    expect(await store.acknowledge(queue, taken!.receipt_handle)).toBe(false);

    const { queue: fifo } = await store.ensureQueue('f', {
      visibility_timeout_seconds: 1,
      fifo_queue: true,
      content_based_deduplication: true,
    });
    await store.enqueue(fifo, { body: 'ordered', groupId: 'g' });
    const [ordered] = (await store.receive(fifo)).messages;
    now += 2000;
    expect(await store.acknowledge(fifo, ordered!.receipt_handle)).toBe(false);
  });

  test('deleting a queue removes all of its rows and no others', async () => {
    const { queue } = await store.ensureQueue('q');
    const { queue: other } = await store.ensureQueue('other');
    for (let i = 0; i < 30; i++) await store.enqueue(queue, { body: `${i}` });
    await store.enqueue(other, { body: 'kept' });
    await operations.deleteQueue('q');
    for (let i = 0; i < 100; i++) await new Promise((resolve) => setImmediate(resolve));
    expect([...db.rows.values()].filter((row) => row.pk.includes(queue.generation))).toEqual([]);
    await expect(store.cleanupDeletedQueue(other)).rejects.toMatchObject({ code: 'InvalidParameterValue' });
    expect(bodies(await store.receive(other))).toEqual(['kept']);
  });

  test('table TTL covers standard deliveries and never a FIFO chain', async () => {
    const { queue } = await store.ensureQueue('q', { message_retention_period_seconds: 60 });
    const { queue: fifo } = await store.ensureQueue('f', { fifo_queue: true, content_based_deduplication: true });
    await store.enqueue(queue, { body: 'a' });
    await store.enqueue(fifo, { body: 'b', groupId: 'g' });
    const rows = [...db.rows.values()];
    const delivery = (generation: string) => rows.find((row) => row.pk.includes(generation) && row.sk.startsWith('d#'))!;
    expect(delivery(queue.generation).ttl as number).toBeGreaterThan((now + 60_000) / 1000);
    expect(delivery(fifo.generation).ttl).toBeUndefined();
    expect(rows.find((row) => row.sk.startsWith('g#'))!.ttl).toBeUndefined();
  });
});

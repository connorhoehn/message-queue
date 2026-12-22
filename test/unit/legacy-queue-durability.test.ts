import { jest } from '@jest/globals';
import { InMemoryBatchedQueue } from 'distributed-core/messaging-queue';
import { QueueInstance } from '../../src/services/QueueInstance.js';
import { QueueService } from '../../src/services/QueueService.js';
import { DdbMessageStore } from '../../src/storage/DdbMessageStore.js';
import type { QueueConfiguration } from '../../src/types/index.js';
import { FakeDynamo } from '../helpers/fake-dynamo.js';

const configuration = (extra: Partial<QueueConfiguration> = {}): QueueConfiguration => ({
  queue_name: 'q',
  visibility_timeout_seconds: 30,
  message_retention_period_seconds: 345600,
  max_message_size_bytes: 262144,
  receive_wait_time_seconds: 0,
  delay_seconds: 0,
  fifo_queue: false,
  content_based_deduplication: false,
  ...extra,
});
const fifo = { fifo_queue: true, content_based_deduplication: true };
const FAKE_TIMERS = {
  now: 1_800_000_000_000,
  doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'],
} as const;

describe('legacy queue durability', () => {
  const services: QueueService[] = [];
  const instances: QueueInstance[] = [];
  beforeEach(() => {
    jest.useFakeTimers({ ...FAKE_TIMERS, doNotFake: [...FAKE_TIMERS.doNotFake] });
  });
  afterEach(async () => {
    await Promise.all(services.splice(0).map((service) => service.shutdown()));
    await Promise.all(instances.splice(0).map((instance) => instance.shutdown()));
    jest.useRealTimers();
  });

  async function boot(db: FakeDynamo) {
    const store = new DdbMessageStore({ tableName: 'mq' });
    (store as unknown as { docClient: unknown }).docClient = db;
    const service = new QueueService({ messageStore: store });
    services.push(service);
    await service.hydrateFromStore();
    return { service, store };
  }
  function memoryQueue(extra: Partial<QueueConfiguration>) {
    const instance = new QueueInstance(configuration(extra), new InMemoryBatchedQueue());
    instances.push(instance);
    return instance;
  }

  it('delivers delayed messages after a restart, and not before their delay', async () => {
    const db = new FakeDynamo();
    const first = (await boot(db)).service;
    await first.createQueue({ queue_name: 'q', configuration: {} });
    await first.sendMessage({ queue_name: 'q', message_body: 'single', delay_seconds: 60 });
    await first.sendMessageBatch({
      queue_name: 'q',
      entries: [
        { id: '1', message_body: 'batched', delay_seconds: 60 },
        { id: '2', message_body: 'now' },
      ],
    });
    await first.shutdown();

    const second = (await boot(db)).service;
    const receive = async () =>
      (await second.receiveMessage({ queue_name: 'q', max_number_of_messages: 10 })).messages;
    const early = await receive();
    expect(early.map((m) => m.body)).toEqual(['now']);
    await jest.advanceTimersByTimeAsync(61_000);
    const late = (await receive()).filter((m) => m.body !== 'now');
    expect(late.map((m) => m.body).sort()).toEqual(['batched', 'single']);
    for (const m of late) await second.deleteMessage({ queue_name: 'q', receipt_handle: m.receipt_handle });
    expect([...db.rows.values()].filter((row) => row.sk.startsWith('msg#'))).toHaveLength(1);
  });

  it('refuses a delayed send that could not be stored', async () => {
    const db = new FakeDynamo();
    const { service } = await boot(db);
    await service.createQueue({ queue_name: 'q', configuration: {} });
    db.before = (name) => {
      if (name === 'BatchWriteCommand') throw new Error('store down');
    };
    await expect(
      service.sendMessage({ queue_name: 'q', message_body: 'x', delay_seconds: 60 }),
    ).rejects.toThrow('store down');
  });

  it('redelivers an expired FIFO message ahead of younger ones of its group', async () => {
    const queue = memoryQueue({ ...fifo, visibility_timeout_seconds: 5 });
    for (const [group, body] of [['a', 'a1'], ['b', 'b1'], ['a', 'a2'], ['a', 'a3'], ['b', 'b2']])
      await queue.sendMessage({ queue_name: 'q', message_body: body!, message_group_id: group });
    const lost = await queue.receiveMessage({ queue_name: 'q', max_number_of_messages: 10 });
    expect(lost.messages.map((m) => m.body)).toEqual(['a1', 'b1']);
    await jest.advanceTimersByTimeAsync(6_000);
    const order: string[] = [];
    for (let i = 0; i < 5; i++) {
      const [message] = (await queue.receiveMessage({ queue_name: 'q' })).messages;
      order.push(message!.body);
      await queue.deleteMessage({ queue_name: 'q', receipt_handle: message!.receipt_handle });
    }
    expect(order).toEqual(['a1', 'b1', 'a2', 'a3', 'b2']);
  });

  it('removes the durable row of an acknowledged message behind more than one page', async () => {
    const db = new FakeDynamo(500_000);
    const { service, store } = await boot(db);
    await service.createQueue({ queue_name: 'q', configuration: {} });
    for (let i = 0; i < 8; i++) {
      jest.setSystemTime(FAKE_TIMERS.now + i);
      await service.sendMessage({ queue_name: 'q', message_body: `${i}`.repeat(200_000) });
    }
    const { messages } = await service.receiveMessage({ queue_name: 'q', max_number_of_messages: 10 });
    const queries: string[] = [];
    db.before = (name) => void queries.push(name);
    await service.deleteMessage({ queue_name: 'q', receipt_handle: messages[7]!.receipt_handle });
    expect([...db.rows.values()].filter((row) => row.sk.startsWith('msg#'))).toHaveLength(7);
    expect(queries).toEqual(['DeleteCommand']);
    // A caller that only knows the id still finds the row.
    await store.deleteMessage('q', messages[6]!.message_id);
    expect(await store.loadPending('q')).toHaveLength(6);
  });

  it('accepts the retry of a FIFO send that failed to store', async () => {
    const db = new FakeDynamo();
    const { service } = await boot(db);
    await service.createQueue({ queue_name: 'q', configuration: fifo });
    let failures = 2;
    db.before = (name) => {
      if (name === 'BatchWriteCommand' && failures-- > 0) throw new Error('store down');
    };
    const single = { queue_name: 'q', message_body: 'one', message_group_id: 'g' };
    const batch = { queue_name: 'q', entries: [{ id: '1', message_body: 'two', message_group_id: 'h' }] };
    await expect(service.sendMessage(single)).rejects.toThrow('store down');
    await expect(service.sendMessageBatch(batch)).rejects.toThrow('store down');
    await service.sendMessage(single);
    expect((await service.sendMessageBatch(batch)).successful).toHaveLength(1);
    await expect(service.sendMessage(single)).rejects.toThrow('DuplicateMessage');
    const { messages } = await service.receiveMessage({ queue_name: 'q', max_number_of_messages: 10 });
    expect(messages.map((m) => m.body)).toEqual(['one', 'two']);
  });

  it('caps the replay log by bytes and keeps the newest messages', async () => {
    const queue = memoryQueue({ max_message_size_bytes: 20 * 1024 * 1024 });
    for (const letter of ['a', 'b', 'c', 'd', 'e'])
      await queue.sendMessage({ queue_name: 'q', message_body: letter.repeat(20 * 1024 * 1024) });
    const target = memoryQueue({ max_message_size_bytes: 20 * 1024 * 1024 });
    expect(await queue.replayMessages({ fromOffset: 0, targetQueue: target })).toBe(3);
    const { messages } = await target.receiveMessage({ queue_name: 'q', max_number_of_messages: 10 });
    expect(messages.map((m) => m.body[0])).toEqual(['c', 'd', 'e']);
  });
});

import { jest } from '@jest/globals';
import type { Envelope } from 'distributed-core/messaging-queue';
import { QueueService } from '../services/QueueService.js';
import { InMemoryLeaseStore } from '../storage/InMemoryLeaseStore.js';
import type { MessageStore } from '../storage/MessageStore.js';
import type { QueueConfiguration } from '../types/index.js';

// Survives QueueService replacement, but deliberately isn't InMemoryMessageStore:
// that class opts out of the durable wrapper entirely.
function persistentStore() {
  const configs = new Map<string, QueueConfiguration>();
  const messages = new Map<string, Map<string, Envelope<unknown>>>();
  const store: MessageStore = {
    async init() {}, async shutdown() {},
    async putQueueConfig(config) { configs.set(config.queue_name, config); },
    async getQueueConfig(name) { return configs.get(name) ?? null; },
    async listQueueNames() { return [...configs.keys()]; },
    async deleteQueue(name) { configs.delete(name); messages.delete(name); },
    async putMessage(name, envelope) {
      if (!messages.has(name)) messages.set(name, new Map());
      messages.get(name)!.set(envelope.id, structuredClone(envelope));
    },
    async putMessageBatch(name, envelopes) {
      for (const envelope of envelopes) await store.putMessage(name, envelope);
    },
    async deleteMessage(name, id) { messages.get(name)?.delete(id); },
    async loadPending(name) { return structuredClone([...(messages.get(name)?.values() ?? [])]); },
    async approximateMessageCount(name) { return messages.get(name)?.size ?? 0; },
  };
  return store;
}

describe('durable acknowledgement through QueueService', () => {
  const services: QueueService[] = [];
  function service(store: MessageStore, leaseStore = new InMemoryLeaseStore()) {
    const result = new QueueService({ messageStore: store, leaseStore });
    services.push(result);
    return result;
  }
  afterEach(async () => {
    await Promise.all(services.splice(0).map(svc => svc.shutdownAll()));
  });

  it('rejects a failed durable delete and permits retry with the same receipt', async () => {
    const store = persistentStore();
    const svc = service(store);
    await svc.createQueue({ queue_name: 'ack', configuration: {} });
    await svc.sendMessage({ queue_name: 'ack', message_body: 'survive' });
    const { messages } = await svc.receiveMessage({ queue_name: 'ack' });
    const receipt = { queue_name: 'ack', receipt_handle: messages[0].receipt_handle };
    jest.spyOn(store, 'deleteMessage').mockRejectedValueOnce(new Error('store offline'));
    await expect(svc.deleteMessage(receipt)).rejects.toThrow('store offline');
    expect(await store.approximateMessageCount('ack')).toBe(1);
    await expect(svc.deleteMessage(receipt)).resolves.toEqual({ success: true });
    expect(await store.approximateMessageCount('ack')).toBe(0);
    await svc.shutdownAll();
    const recovered = service(store);
    await recovered.hydrateFromStore();
    expect((await recovered.receiveMessage({ queue_name: 'ack' })).messages).toEqual([]);
  });

  it('an acknowledgement after restart removes the recovered body, not only its receipt', async () => {
    const store = persistentStore();
    const leases = new InMemoryLeaseStore();
    const first = service(store, leases);
    await first.createQueue({ queue_name: 'restart', configuration: {} });
    await first.sendMessage({ queue_name: 'restart', message_body: 'survive' });
    const { messages } = await first.receiveMessage({ queue_name: 'restart' });
    await first.shutdownAll();
    const recovered = service(store, leases);
    await recovered.hydrateFromStore();
    await recovered.deleteMessage({ queue_name: 'restart', receipt_handle: messages[0].receipt_handle });
    expect(await store.approximateMessageCount('restart')).toBe(0);
    expect((await recovered.receiveMessage({ queue_name: 'restart' })).messages).toEqual([]);
  });

  it('an old receipt cannot delete a message already leased by a new consumer', async () => {
    const store = persistentStore();
    const leases = new InMemoryLeaseStore();
    const first = service(store, leases);
    await first.createQueue({ queue_name: 'reclaimed', configuration: {} });
    await first.sendMessage({ queue_name: 'reclaimed', message_body: 'survive' });
    const old = await first.receiveMessage({ queue_name: 'reclaimed' });
    await first.shutdownAll();
    const recovered = service(store, leases);
    await recovered.hydrateFromStore();
    const current = await recovered.receiveMessage({ queue_name: 'reclaimed' });
    await expect(recovered.deleteMessage({ queue_name: 'reclaimed', receipt_handle: old.messages[0].receipt_handle }))
      .rejects.toThrow('no longer active');
    expect(await store.approximateMessageCount('reclaimed')).toBe(1);
    await recovered.deleteMessage({ queue_name: 'reclaimed', receipt_handle: current.messages[0].receipt_handle });
    expect(await store.approximateMessageCount('reclaimed')).toBe(0);
  });
});

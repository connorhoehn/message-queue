import { jest } from '@jest/globals';
import { openQueueRuntime } from '../src/runtime/openQueueRuntime.js';
import { InMemoryMessageStore } from '../src/storage/InMemoryMessageStore.js';
import { InMemoryLeaseStore } from '../src/storage/InMemoryLeaseStore.js';

it('closes earlier resources and the failing resource on partial runtime startup', async () => {
  const order: string[] = [];
  const messageClose = jest.spyOn(InMemoryMessageStore.prototype, 'shutdown').mockImplementation(async () => { order.push('messages'); });
  const leaseClose = jest.spyOn(InMemoryLeaseStore.prototype, 'shutdown').mockImplementation(async () => { order.push('leases'); });
  const failed = jest.spyOn(InMemoryLeaseStore.prototype, 'init').mockRejectedValue(new Error('lease init failed'));
  try {
    await expect(openQueueRuntime('memory')).rejects.toThrow('lease init failed');
    expect(order).toEqual(['leases', 'messages']);
  } finally { failed.mockRestore(); messageClose.mockRestore(); leaseClose.mockRestore(); }
});

import { appendGroupWrites, groupKey } from '../../src/storage/delivery/fifo.js';
import type { DeliveryQueue } from '../../src/storage/delivery/DeliveryStore.js';

const queue = { name: 'orders.fifo', generation: 'g1' } as DeliveryQueue;
const group = (tail: number) => ({ ...groupKey(queue, 'a'), head: 1, tail });

describe('appendGroupWrites', () => {
  it('moves the tail and links the previous message', () => {
    expect(appendGroupWrites('t', queue, 'a', 5, group(4))).toHaveLength(2);
  });

  it.each([5, 6])('a tail already at %i fails its condition instead of touching a row twice', (tail) => {
    const writes = appendGroupWrites('t', queue, 'a', 5, group(tail));
    expect(writes).toHaveLength(1);
    expect(writes[0]!.Update).toMatchObject({
      ConditionExpression: 'tail = :previous AND tail < :first',
      ExpressionAttributeValues: { ':previous': tail, ':first': 5 },
    });
  });
});

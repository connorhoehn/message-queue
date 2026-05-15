// InMemoryMessageStore — default MessageStore that adds zero overhead.
//
// Backwards-compat target: all 69 existing tests + production behavior
// stay byte-identical when MESSAGE_QUEUE_STORE is unset or set to
// "memory". Treats every operation as a no-op (queue config + bodies
// already live in the in-memory BatchedQueue + QueueService.queues map).

import type { Envelope } from 'distributed-core/messaging-queue';
import type { QueueConfiguration } from '../types/index.js';
import type { MessageStore } from './MessageStore.js';

export class InMemoryMessageStore implements MessageStore {
  async init(): Promise<void> {
    // no-op
  }

  async shutdown(): Promise<void> {
    // no-op
  }

  async putQueueConfig(_config: QueueConfiguration): Promise<void> {
    // no-op — QueueService.queues is the source of truth
  }

  async getQueueConfig(_queueName: string): Promise<QueueConfiguration | null> {
    return null;
  }

  async listQueueNames(): Promise<string[]> {
    return [];
  }

  async deleteQueue(_queueName: string): Promise<void> {
    // no-op
  }

  async putMessage(_queueName: string, _envelope: Envelope<unknown>): Promise<void> {
    // no-op
  }

  async putMessageBatch(
    _queueName: string,
    _envelopes: ReadonlyArray<Envelope<unknown>>,
  ): Promise<void> {
    // no-op
  }

  async deleteMessage(_queueName: string, _envelopeId: string): Promise<void> {
    // no-op
  }

  async loadPending(_queueName: string): Promise<Envelope<unknown>[]> {
    return [];
  }

  async approximateMessageCount(_queueName: string): Promise<number> {
    return 0;
  }
}

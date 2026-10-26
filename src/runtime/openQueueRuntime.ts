import { QueueService } from "../services/QueueService.js";
import { consumerGroupManager } from "../services/ConsumerGroupManager.js";
import {
  createConsumerOffsetStore,
  createDlqStore,
  createLeaseStore,
  createMessageStore,
  createQueueMetadataStore,
} from "../storage/QueueStorageFactory.js";
import { openDeliveryStore } from "../storage/delivery/openDeliveryStore.js";
import type { MessageStoreKind } from "../storage/kind.js";

/** Register cleanup as resources open, including rollback of partial startup. */
export async function openQueueRuntime(kind: MessageStoreKind) {
  const opened: Array<{ shutdown(): Promise<void> }> = [];
  const shutdownStorage = async () => {
    const failures: unknown[] = [];
    for (const resource of opened.splice(0).reverse()) {
      try {
        await resource.shutdown();
      } catch (error) {
        failures.push(error);
      }
    }
    if (failures.length)
      throw new AggregateError(failures, "Queue storage cleanup failed");
  };
  let queueService: QueueService | undefined;
  try {
    if (kind === "ddb-v2") {
      const delivery = await openDeliveryStore();
      opened.push(delivery);
      queueService = new QueueService({ deliveryStore: delivery.store });
      return {
        queueService,
        checkReady: delivery.checkReady,
        shutdownStorage,
        transactional: true,
      };
    }
    const messageStore = await createMessageStore({ kind, forceNew: true });
    opened.push(messageStore);
    const leaseStore = await createLeaseStore({ kind, forceNew: true });
    opened.push(leaseStore);
    const dlqStore = await createDlqStore({ kind, forceNew: true });
    opened.push(dlqStore);
    const queueMetadataStore = await createQueueMetadataStore({
      kind,
      forceNew: true,
    });
    opened.push(queueMetadataStore);
    const consumerOffsetStore = await createConsumerOffsetStore({
      kind,
      forceNew: true,
    });
    opened.push(consumerOffsetStore);
    queueService = new QueueService({
      messageStore,
      leaseStore,
      dlqStore,
      queueMetadataStore,
    });
    await queueService.hydrateFromStore();
    consumerGroupManager.setConsumerOffsets(consumerOffsetStore);
    const checkReady =
      kind === "ddb"
        ? async () => {
            if (!messageStore.checkReady)
              throw new Error("Durable store has no readiness probe");
            await messageStore.checkReady();
          }
        : undefined;
    return { queueService, checkReady, shutdownStorage, transactional: false };
  } catch (error) {
    try {
      await queueService?.shutdownAll(5000);
    } finally {
      await shutdownStorage();
    }
    throw error;
  }
}

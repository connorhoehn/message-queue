import type {
  QueueSubscription,
  SubscriptionHandle,
  SubscriptionMember,
  SubscriptionHistoryOptions,
  SubscriptionHistoryPage,
} from "../../client/types.cjs";
import type { DeliveryQueue, DeliveryWriteOptions } from "./DeliveryStore.js";

/** Lifetime and replay progress are durable; worker membership is independent. */
export interface SubscriptionStore {
  inventoryHistory(
    queue: DeliveryQueue,
    options?: SubscriptionHistoryOptions,
  ): Promise<SubscriptionHistoryPage>;
  ensure(
    queue: DeliveryQueue,
    id: string,
    startPosition: "earliest" | "latest",
    options?: DeliveryWriteOptions,
  ): Promise<{ subscription: QueueSubscription; created: boolean }>;
  get(
    queue: DeliveryQueue,
    id: string,
    options?: DeliveryWriteOptions,
  ): Promise<QueueSubscription | null>;
  remove(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    options?: DeliveryWriteOptions,
  ): Promise<boolean>;
  expand(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    options?: DeliveryWriteOptions & { maxItems?: number },
  ): Promise<{ cursor: number; pending: boolean; copied: number }>;
  join(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    memberId: string,
    leaseSeconds?: number,
    options?: DeliveryWriteOptions,
  ): Promise<SubscriptionMember>;
  heartbeat(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    member: SubscriptionMember,
    leaseSeconds?: number,
    options?: DeliveryWriteOptions,
  ): Promise<SubscriptionMember>;
  leave(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    member: SubscriptionMember,
    options?: DeliveryWriteOptions,
  ): Promise<boolean>;
  commitOffset(
    queue: DeliveryQueue,
    subscription: SubscriptionHandle,
    member: SubscriptionMember,
    offset: number,
    options?: DeliveryWriteOptions,
  ): Promise<void>;
}

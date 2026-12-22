import type { SubscriptionStore } from "./SubscriptionStore.js";
import type { SubscriptionHandle } from "../../client/types.cjs";
import type { Message, QueueConfiguration } from "../../client/types.cjs";

/** An incarnation, not just a name. Receipts from a deleted queue never cross it. */
export interface DeliveryQueue {
  name: string;
  generation: string;
  configuration: QueueConfiguration;
}

export interface DeliveryWriteOptions {
  signal?: AbortSignal;
}

export interface EnqueueDelivery extends DeliveryWriteOptions {
  body: string;
  attributes?: Record<string, string>;
  systemAttributes?: Record<string, string>;
  delaySeconds?: number;
  groupId?: string;
  dedupId?: string;
}

/** A message carried over from another store, keeping its id and times (epoch ms). */
export interface ImportDelivery extends DeliveryWriteOptions {
  sourceId: string;
  body: string;
  attributes?: Record<string, string>;
  systemAttributes?: Record<string, string>;
  groupId?: string;
  dedupId?: string;
  sentAt: number;
  eligibleAt: number;
  expiresAt: number;
}

export interface ReceiveDelivery extends DeliveryWriteOptions {
  subscription?: SubscriptionHandle;
  maxMessages?: number;
  visibilitySeconds?: number;
  /** Bounded discovery; the next call can resume without hydrating the queue. */
  cursor?: string;
  maxPages?: number;
}

export interface DeliveryPage {
  messages: Message[];
  /** Advisory discovery cursor. It never authorizes a claim. */
  cursor?: string;
  /** Epoch ms at which a message at or before `cursor` may be receivable again. */
  revisitAt?: number;
}

/**
 * Storage owns delivery authority. A returned message already has a committed
 * attempt; a refused/stale mutation returns false, while storage failure throws.
 * This is deliberately separate from the legacy body-only MessageStore.
 */
export interface DeliveryStore {
  /** Explicitly absent on custom stores without durable subscriptions. */
  readonly subscriptions?: SubscriptionStore;
  listQueues(
    prefix?: string,
    options?: DeliveryWriteOptions,
  ): Promise<DeliveryQueue[]>;
  inspect(
    queue: DeliveryQueue,
    options?: DeliveryWriteOptions,
  ): Promise<{ ready: number; inFlight: number; delayed: number }>;
  ensureQueue(
    name: string,
    configuration?: Partial<QueueConfiguration>,
    options?: DeliveryWriteOptions,
  ): Promise<{
    queue: DeliveryQueue;
    created: boolean;
    conflicts: Array<{ field: string; current: unknown; requested: unknown }>;
  }>;
  getQueue(
    name: string,
    options?: DeliveryWriteOptions,
  ): Promise<DeliveryQueue | null>;
  deleteQueue(
    queue: DeliveryQueue,
    options?: DeliveryWriteOptions,
  ): Promise<boolean>;
  /**
   * Physically remove what a deleted queue left behind; returns the row count.
   * Refuses a generation that is still active. Absent on stores that clean up
   * in `deleteQueue`.
   */
  cleanupDeletedQueue?(
    queue: DeliveryQueue,
    options?: DeliveryWriteOptions,
  ): Promise<number>;
  enqueue(
    queue: DeliveryQueue,
    message: EnqueueDelivery,
  ): Promise<{ messageId: string; md5: string; sequence: string }>;
  receive(
    queue: DeliveryQueue,
    options?: ReceiveDelivery,
  ): Promise<DeliveryPage>;
  acknowledge(
    queue: DeliveryQueue,
    receipt: string,
    options?: DeliveryWriteOptions,
  ): Promise<boolean>;
  renew(
    queue: DeliveryQueue,
    receipt: string,
    visibilitySeconds: number,
    options?: DeliveryWriteOptions,
  ): Promise<string | null>;
}

export class DeliveryStoreError extends Error {
  constructor(
    public readonly code:
      | "UnsupportedOperation"
      | "InvalidParameterValue"
      | "StaleQueue"
      | "StaleSubscription"
      | "StaleMember"
      | "SubscriptionConflict"
      | "LegacyHistory"
      | "DeadLetterUnavailable"
      | "Contention"
      | "CorruptState",
    message: string,
  ) {
    super(message);
    this.name = "DeliveryStoreError";
  }
}

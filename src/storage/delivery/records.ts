import type {
  SubscriptionHandle,
  QueueSubscription,
  SubscriptionMember,
} from "../../client/types.cjs";
import type { TransactWriteCommandInput } from "@aws-sdk/lib-dynamodb";
import type { DeliveryQueue } from "./DeliveryStore.js";

export type Key = { pk: string; sk: string };
export type Write = NonNullable<
  TransactWriteCommandInput["TransactItems"]
>[number];
export interface QueueRow extends DeliveryQueue, Key {
  schemaVersion: 2;
  nextSequence: number;
}
export interface DeliveryRow extends Key {
  subscription?: SubscriptionHandle;
  sequence: number;
  messageId: string;
  eligibleAt: number;
  expiresAt: number;
  receiveCount: number;
  receipt?: string;
  leaseUntil?: number;
  firstReceivedAt?: number;
  groupId?: string;
  nextSequence?: number;
  ttl?: number;
}
/**
 * Table TTL for a delivery row, a day after it can no longer be delivered. FIFO
 * rows carry none: a row is a link in its group's chain, and removing it outside
 * the transaction that advances the head would strand the messages behind it.
 */
export const deliveryTtl = (
  groupId: string | undefined,
  expiresAt: number,
): { ttl?: number } =>
  groupId ? {} : { ttl: Math.ceil(expiresAt / 1000) + 86400 };
export interface AppendRow extends Key {
  messageId: string;
  sequence: number;
  body: string;
  md5: string;
  attributes: Record<string, string>;
  systemAttributes: Record<string, string>;
  sentAt: number;
  /** Present on new writes. Older v2 append records cannot prove their delay. */
  eligibleAt?: number;
  groupId?: string;
  dedupId?: string;
  expiresAt: number;
}
/** One per imported source message, committed with its enqueue. */
export interface ImportRow extends Key {
  sourceId: string;
  sequence: number;
  importedAt: number;
}
export interface ReceiptRow extends Key {
  deliverySk: string;
  receipt: string;
}

export const directory = "v2#queues";
export const sequenceKey = (sequence: number) =>
  String(sequence).padStart(16, "0");
export const partition = (queue: DeliveryQueue) =>
  `v2#queue#${queue.name}#${queue.generation}`;
export const pointerKey = (name: string): Key => ({ pk: directory, sk: name });
export const scopeName = (subscription?: SubscriptionHandle) =>
  subscription ? `sub-${subscription.generation}` : "default";
export const deliveryPrefix = (subscription?: SubscriptionHandle) =>
  `d#${scopeName(subscription)}#`;
export const subscriptionKey = (queue: DeliveryQueue, id: string): Key => ({
  pk: partition(queue),
  sk: `s#${id}`,
});
export interface SubscriptionRow extends QueueSubscription, Key {}
export interface MemberRow extends SubscriptionMember, Key {}
export const memberKey = (
  queue: DeliveryQueue,
  subscription: SubscriptionHandle,
  id: string,
): Key => ({ pk: partition(queue), sk: `m#${subscription.generation}#${id}` });
export const publicSubscription = (
  row: SubscriptionRow,
): QueueSubscription => ({
  id: row.id,
  generation: row.generation,
  startPosition: row.startPosition,
  cursor: row.cursor,
  committedOffset: row.committedOffset,
});
export const deliveryKey = (
  queue: DeliveryQueue,
  sequence: number,
  subscription?: SubscriptionHandle,
): Key => ({
  pk: partition(queue),
  sk: `${deliveryPrefix(subscription)}${sequenceKey(sequence)}`,
});
export const appendKey = (queue: DeliveryQueue, sequence: number): Key => ({
  pk: partition(queue),
  sk: `a#${sequenceKey(sequence)}`,
});
export const receiptKey = (queue: DeliveryQueue, receipt: string): Key => ({
  pk: partition(queue),
  sk: `r#${receipt}`,
});
export const importPrefix = "i#";
export const importKey = (queue: DeliveryQueue, sourceId: string): Key => ({
  pk: partition(queue),
  sk: `${importPrefix}${sourceId}`,
});
export const publicQueue = (row: QueueRow): DeliveryQueue => ({
  name: row.name,
  generation: row.generation,
  configuration: row.configuration,
});

export interface GroupRow extends Key {
  head: number;
  tail: number;
}
export interface AcceptedDelivery {
  messageId: string;
  md5: string;
  sequence: string;
}
export interface DedupRow extends Key {
  expiresAt: number;
  accepted: AcceptedDelivery;
}

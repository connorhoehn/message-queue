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
}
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
export const deliveryKey = (queue: DeliveryQueue, sequence: number): Key => ({
  pk: partition(queue),
  sk: `d#default#${sequenceKey(sequence)}`,
});
export const appendKey = (queue: DeliveryQueue, sequence: number): Key => ({
  pk: partition(queue),
  sk: `a#${sequenceKey(sequence)}`,
});
export const receiptKey = (queue: DeliveryQueue, receipt: string): Key => ({
  pk: partition(queue),
  sk: `r#${receipt}`,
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

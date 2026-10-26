import { createHash } from "node:crypto";
import type { DeliveryQueue } from "./DeliveryStore.js";
import {
  deliveryKey,
  partition,
  type Key,
  type Write,
  type GroupRow,
  type DeliveryRow,
} from "./records.js";

const hash = (value: unknown) =>
  createHash("sha256").update(JSON.stringify(value)).digest("hex");
export const groupKey = (queue: DeliveryQueue, groupId: string): Key => ({
  pk: partition(queue),
  sk: `g#default#${hash(groupId)}`,
});
export const dedupKey = (
  queue: DeliveryQueue,
  groupId: string,
  dedupId: string,
): Key => ({
  pk: partition(queue),
  sk: `x#${hash([queue.configuration.deduplication_scope === "messageGroup" ? groupId : null, dedupId])}`,
});

/** Link the previous tail and advance the group in the enqueue transaction. */
export function appendGroupWrites(
  table: string,
  queue: DeliveryQueue,
  groupId: string,
  sequence: number,
  group: GroupRow | null,
): Write[] {
  const key = groupKey(queue, groupId);
  if (!group)
    return [
      {
        Put: {
          TableName: table,
          Item: { ...key, head: sequence, tail: sequence },
          ConditionExpression: "attribute_not_exists(pk)",
        },
      },
    ];
  return [
    {
      Update: {
        TableName: table,
        Key: key,
        UpdateExpression: "SET tail = :next",
        ConditionExpression: "tail = :previous",
        ExpressionAttributeValues: {
          ":previous": group.tail,
          ":next": sequence,
        },
      },
    },
    {
      Update: {
        TableName: table,
        Key: deliveryKey(queue, group.tail),
        UpdateExpression: "SET nextSequence = :next",
        ConditionExpression:
          "groupId = :group AND attribute_not_exists(nextSequence)",
        ExpressionAttributeValues: { ":group": groupId, ":next": sequence },
      },
    },
  ];
}

export function headGuard(
  table: string,
  queue: DeliveryQueue,
  delivery: DeliveryRow,
): Write {
  return {
    ConditionCheck: {
      TableName: table,
      Key: groupKey(queue, delivery.groupId!),
      ConditionExpression: "head = :sequence",
      ExpressionAttributeValues: { ":sequence": delivery.sequence },
    },
  };
}

/** A concurrent enqueue changes tail; an empty-head removal must then retry. */
export function removeHeadWrite(
  table: string,
  queue: DeliveryQueue,
  delivery: DeliveryRow,
): Write {
  const Key = groupKey(queue, delivery.groupId!);
  if (delivery.nextSequence !== undefined)
    return {
      Update: {
        TableName: table,
        Key,
        UpdateExpression: "SET head = :next",
        ConditionExpression: "head = :sequence",
        ExpressionAttributeValues: {
          ":sequence": delivery.sequence,
          ":next": delivery.nextSequence,
        },
      },
    };
  return {
    Delete: {
      TableName: table,
      Key,
      ConditionExpression: "head = :sequence AND tail = :sequence",
      ExpressionAttributeValues: { ":sequence": delivery.sequence },
    },
  };
}

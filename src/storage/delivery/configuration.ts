import type { QueueConfiguration } from "../../client/types.cjs";
import { DeliveryStoreError } from "./DeliveryStore.js";
import { isValidQueueName } from "../../queue-name.js";

/** 365 days: the longest retention any declared catalog event requests. */
export const MAX_RETENTION_SECONDS = 365 * 24 * 60 * 60;

export function boundedInteger(
  value: number,
  min: number,
  max: number,
  field: string,
): number {
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new DeliveryStoreError(
      "InvalidParameterValue",
      `${field} must be an integer between ${min} and ${max}`,
    );
  }
  return value;
}

/** Reject unimplemented policies rather than silently falling back to memory. */
export function deliveryConfiguration(
  name: string,
  input: Partial<QueueConfiguration> = {},
): QueueConfiguration {
  if (
    !isValidQueueName(name) ||
    (input.queue_name !== undefined && input.queue_name !== name)
  ) {
    throw new DeliveryStoreError("InvalidParameterValue", "Invalid queue name");
  }
  const config: QueueConfiguration = {
    queue_name: name,
    visibility_timeout_seconds: 30,
    message_retention_period_seconds: 345600,
    max_message_size_bytes: 262144,
    receive_wait_time_seconds: 0,
    delay_seconds: 0,
    fifo_queue: false,
    content_based_deduplication: false,
    ...input,
  };
  boundedInteger(
    config.visibility_timeout_seconds,
    0,
    43200,
    "visibility_timeout_seconds",
  );
  // Retention only sets each body's expiry. The legacy store accepted the
  // event-catalog declarations' 30/90/365-day retention when it created
  // queues, so the transactional store must accept the same policies or a
  // migration would refuse every existing queue (C9).
  boundedInteger(
    config.message_retention_period_seconds,
    60,
    MAX_RETENTION_SECONDS,
    "message_retention_period_seconds",
  );
  boundedInteger(
    config.max_message_size_bytes,
    1,
    262144,
    "max_message_size_bytes",
  );
  boundedInteger(
    config.receive_wait_time_seconds,
    0,
    20,
    "receive_wait_time_seconds",
  );
  boundedInteger(config.delay_seconds, 0, 900, "delay_seconds");
  if (config.redrive_policy) {
    boundedInteger(
      config.redrive_policy.max_receive_count,
      1,
      1000,
      "max_receive_count",
    );
    deadLetterTarget(config.redrive_policy.dead_letter_target_arn);
  }
  if (
    typeof config.fifo_queue !== "boolean" ||
    typeof config.content_based_deduplication !== "boolean" ||
    (name.endsWith(".fifo") && !config.fifo_queue) ||
    (!config.fifo_queue &&
      (config.content_based_deduplication ||
        config.deduplication_scope !== undefined)) ||
    (config.deduplication_scope !== undefined &&
      !["queue", "messageGroup"].includes(config.deduplication_scope))
  ) {
    throw new DeliveryStoreError(
      "InvalidParameterValue",
      "Invalid FIFO or deduplication configuration",
    );
  }
  if (
    (config.fifo_throughput_limit !== undefined &&
      config.fifo_throughput_limit !== "perQueue") ||
    config.message_schema_enforce ||
    config.max_inflight_messages ||
    config.max_depth ||
    config.backpressure_threshold
  ) {
    throw new DeliveryStoreError(
      "UnsupportedOperation",
      "Delivery v2 does not yet support per-group throughput limits, enforced schemas or quotas",
    );
  }
  return config;
}

export function deadLetterTarget(arn: string): string {
  // Match the broker's public ARN, with no implicit cross-service destination.
  const prefix = "arn:message-queue:queue:";
  const name =
    typeof arn === "string" && arn.startsWith(prefix)
      ? arn.slice(prefix.length)
      : undefined;
  if (!isValidQueueName(name))
    throw new DeliveryStoreError(
      "InvalidParameterValue",
      "Invalid dead-letter queue ARN",
    );
  return name;
}

function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value !== null && typeof value === "object") {
    return `{${Object.entries(value)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([key, item]) => `${JSON.stringify(key)}:${canonical(item)}`)
      .join(",")}}`;
  }
  return JSON.stringify(value) ?? "undefined";
}

export function configurationConflicts(
  current: QueueConfiguration,
  requested: Partial<QueueConfiguration>,
): Array<{ field: string; current: unknown; requested: unknown }> {
  return Object.entries(requested)
    .filter(
      ([key, value]) =>
        value !== undefined &&
        canonical(current[key as keyof QueueConfiguration]) !==
          canonical(value),
    )
    .map(([field, value]) => ({
      field,
      current: current[field as keyof QueueConfiguration],
      requested: value,
    }));
}

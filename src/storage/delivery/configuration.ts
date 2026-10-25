import type { QueueConfiguration } from "../../client/types.cjs";
import { DeliveryStoreError } from "./DeliveryStore.js";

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

/** C3 supports competing-consumer standard queues; reject unimplemented policy. */
export function deliveryConfiguration(
  name: string,
  input: Partial<QueueConfiguration> = {},
): QueueConfiguration {
  if (
    !/^[A-Za-z0-9_-]{1,80}$/.test(name) ||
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
  boundedInteger(
    config.message_retention_period_seconds,
    60,
    1209600,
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
  if (
    config.fifo_queue ||
    config.content_based_deduplication ||
    config.redrive_policy ||
    config.message_schema_enforce ||
    config.max_inflight_messages ||
    config.max_depth ||
    config.backpressure_threshold
  ) {
    throw new DeliveryStoreError(
      "UnsupportedOperation",
      "Delivery v2 does not yet support FIFO, redrive, enforced schemas or quotas",
    );
  }
  return config;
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

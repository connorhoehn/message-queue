// Type definitions for message queue API

export interface Message {
  message_id: string;
  body: string;
  attributes: Record<string, string>;
  system_attributes: Record<string, string>;
  md5_of_body: string;
  receipt_handle: string;
  sent_timestamp: string;
  first_receive_timestamp?: string;
  approximate_receive_count: number;
  message_group_id?: string;
  message_deduplication_id?: string;
  sequence_number?: string;
}

export interface QueueConfiguration {
  queue_name: string;
  visibility_timeout_seconds: number;
  message_retention_period_seconds: number;
  max_message_size_bytes: number;
  /** Maximum number of in-flight (leased) messages allowed at once. 0 / undefined = unlimited. */
  max_inflight_messages?: number;
  receive_wait_time_seconds: number;
  delay_seconds: number;
  redrive_policy?: RedrivePolicy;
  fifo_queue: boolean;
  content_based_deduplication: boolean;
  deduplication_scope?: 'queue' | 'messageGroup';
  fifo_throughput_limit?: 'perQueue' | 'perMessageGroupId';
  /**
   * JSON Schema object used to validate message bodies server-side.
   *
   * P4.2: when set, defaults to **advisory** — schema is registered
   * for inspection / DLQ enrichment but NOT enforced on send. To
   * enforce, also set `message_schema_enforce: true`.
   */
  message_schema?: Record<string, unknown>;
  /**
   * P4.2: opt-in inline-schema enforcement. When true and
   * `message_schema` is set, sends that fail validation are rejected
   * with `SchemaValidationError`. Default false (advisory).
   */
  message_schema_enforce?: boolean;
  /**
   * P5 Phase 1: hard cap on queue depth (pending + in-flight messages).
   * When a producer tries to enqueue and the queue is at or above this
   * limit, the send is rejected with HTTP 429 QUEUE_DEPTH_EXCEEDED.
   * Absent / 0 = unlimited (default).
   */
  max_depth?: number;
  /**
   * P5.3: when the queue's approximate depth reaches this value,
   * subsequent sends are rejected with `BackpressureError` (HTTP 429
   * + `Retry-After`). Absent / 0 = no backpressure (default).
   *
   * M2-blocking from platform-api's perspective: outbox-drainer
   * silently DLQ's failed publishes after 3 retries, so MQ must
   * signal "slow down" rather than 5xx-fail when depth runs hot.
   */
  backpressure_threshold?: number;
  /**
   * P5.3: value for the `Retry-After` response header (seconds)
   * when backpressure fires. Default 5.
   */
  backpressure_retry_after_seconds?: number;
}

export interface RedrivePolicy {
  dead_letter_target_arn: string;
  max_receive_count: number;
}

export interface SendMessageRequest {
  queue_name: string;
  message_body: string;
  message_attributes?: Record<string, MessageAttributeValue>;
  delay_seconds?: number;
  message_group_id?: string;
  message_deduplication_id?: string;
  producer_id?: string;
  sequence_number?: number;
  /**
   * P4.3 — origin event-catalog declaration. When present, propagated
   * into the envelope's system_attributes and surfaced on any
   * resulting DLQ record so operators can render the schema next to
   * the payload in the catalog's DLQ browser.
   */
  event_name?: string;
  schema_version?: number;
}

export interface MessageAttributeValue {
  string_value?: string;
  binary_value?: Buffer;
  data_type: 'String' | 'Number' | 'Binary';
}

export interface SendMessageResponse {
  message_id: string;
  md5_of_message_body: string;
  md5_of_message_attributes?: string;
  sequence_number?: string;
  /**
   * Phase 5 (wave3-mq-7): set when warn-mode schema validation routed
   * the message to a `{queue}-schema-invalid` sub-queue.
   */
  schema_warnings?: Array<{ path: string; message: string }>;
  /** Sub-queue the warn-mode message was actually written to. */
  schema_invalid_queue?: string;
}

export interface ReceiveMessageRequest {
  queue_name: string;
  max_number_of_messages?: number;
  visibility_timeout?: number;
  wait_time_seconds?: number;
  attribute_names?: string[];
  message_attribute_names?: string[];
  receive_request_attempt_id?: string;
  /**
   * Phase 4 (wave9-e): consumer-group id for fan-out semantics.
   *
   * When set, messages are delivered independently to each group — group-A
   * and group-B both receive the same message (fan-out). Within a single
   * group, multiple concurrent callers compete for messages (competing-
   * consumer semantics), exactly as in Kafka consumer groups.
   *
   * When omitted, legacy single-group competing-consumer behavior is
   * preserved unchanged.
   *
   * DEFERRED (future waves):
   *   - DDB-backed per-group offset persistence (cross-restart resume).
   *   - Cross-node group coordination (today: single-node-authoritative).
   *   - Per-group DLQ semantics.
   *   - Historical message replay for groups registered after messages sent.
   */
  consumer_group_id?: string;
  /**
   * Local-only: aborted when the HTTP caller goes away. A parked long-poll
   * returns empty without leasing, so a consumer that disconnected (a
   * restarted pod, a killed client) does not take the next message and hide
   * it for a visibility timeout. Never serialized to a peer.
   */
  abort_signal?: AbortSignal;
}

export interface ReceiveMessageResponse {
  messages: Message[];
  /**
   * Phase 21-d — populated when the receive route was called with
   * `?validateOnReceive=true`. One entry per returned message,
   * positionally aligned with `messages[]`. Each entry carries the
   * per-message validation report from `validateReceivedMessage`.
   *
   * Consumers inspect `status` ('valid' / 'invalid' / 'skipped') and
   * `mode` ('off' / 'warn' / 'strict') to decide what to do with the
   * message — the receive route itself is non-destructive in v1
   * (never drops or reroutes).
   */
  schema_validation?: Array<{
    message_id: string;
    status: 'valid' | 'invalid' | 'skipped';
    eventName?: string;
    schemaVersion?: number;
    mode?: 'off' | 'warn' | 'strict';
    errors?: Array<{ path: string; message: string }>;
    skipReason?: 'no-event-name' | 'invalid-json' | 'catalog-miss' | 'mode-off';
  }>;
}

export interface DeleteMessageRequest {
  queue_name: string;
  receipt_handle: string;
}

export interface DeleteMessageResponse {
  success: boolean;
}

export interface ChangeMessageVisibilityRequest {
  queue_name: string;
  receipt_handle: string;
  visibility_timeout: number;
}

export interface ChangeMessageVisibilityResponse {
  success: boolean;
  new_receipt_handle?: string;
}

export interface CreateQueueRequest {
  queue_name: string;
  configuration: Partial<QueueConfiguration>;
}

export interface CreateQueueResponse {
  queue_url: string;
  queue_arn: string;
}

/**
 * Result of an idempotent ensure-queue call (Phase 4.1).
 * - 'created': queue did not exist and was created with the requested config.
 * - 'noop':    queue existed with config that matches the request (no change).
 * - 'conflict': queue existed but the requested config differs; `conflicts`
 *               lists per-field deltas so the caller can decide what to do.
 */
export interface EnsureQueueResponse {
  status: 'created' | 'noop' | 'conflict';
  queue_url?: string;
  queue_arn?: string;
  conflicts?: Array<{ field: string; current: unknown; requested: unknown }>;
}

export interface DeleteQueueRequest {
  queue_name: string;
}

export interface DeleteQueueResponse {
  success: boolean;
}

export interface GetQueueAttributesRequest {
  queue_name: string;
  attribute_names?: string[];
}

export interface GetQueueAttributesResponse {
  attributes: Record<string, string>;
}

export interface PurgeQueueRequest {
  queue_name: string;
}

export interface PurgeQueueResponse {
  success: boolean;
}

export interface ErrorResponse {
  error_code: string;
  error_message: string;
  request_id?: string;
}

export interface SendMessageBatchRequest {
  queue_name: string;
  entries: SendMessageBatchEntry[];
}

export interface SendMessageBatchEntry {
  id: string;
  message_body: string;
  message_attributes?: Record<string, MessageAttributeValue>;
  delay_seconds?: number;
  message_group_id?: string;
  message_deduplication_id?: string;
  /** P4.3 — see SendMessageRequest.event_name. */
  event_name?: string;
  schema_version?: number;
}

export interface SendMessageBatchResponse {
  successful: SendMessageBatchResultEntry[];
  failed: BatchResultErrorEntry[];
}

export interface SendMessageBatchResultEntry {
  id: string;
  message_id: string;
  md5_of_message_body: string;
  md5_of_message_attributes?: string;
  sequence_number?: string;
}

export interface BatchResultErrorEntry {
  id: string;
  sender_fault: boolean;
  code: string;
  message: string;
}

export interface RedriveMessageRequest {
  source_queue_name: string;
  target_queue_name: string;
  max_messages?: number;
  /** MQ-Phase 3: skip messages younger than N seconds (default 0). */
  min_age_seconds?: number;
  /** MQ-Phase 3: best-effort caller identifier for the audit log. */
  actor?: string;
  /**
   * MQ-Phase 4.4: when supplied, replay protection. A subsequent
   * redrive with the same key against the same source queue within
   * REDRIVE_IDEMPOTENCY_TTL_SECONDS (default 24h) returns the original
   * audit response without re-running the redrive.
   */
  idempotency_key?: string;
}

export interface RedriveMessageResponse {
  messages_redriven: number;
  /** MQ-Phase 3: audit row id written to the redrive log. */
  audit_id?: string;
  /**
   * MQ-Phase 4.4: present only when the caller supplied an
   * idempotency_key. `true` means this response is a cached replay of
   * a prior call; `false` means the redrive ran and the key was
   * recorded.
   */
  cached?: boolean;
}

// ---- Webhook types ----

export type WebhookEventType =
  | 'dlq_threshold_exceeded'
  | 'queue_depth_exceeded'
  | 'consumer_group_rebalanced'
  | 'message_sent'
  | 'message_received';

export interface WebhookSubscription {
  id: string;
  url: string;
  events: WebhookEventType[];
  enabled: boolean;
  created_at: string;
  dlq_threshold?: number;
  queue_depth_threshold?: number;
}

export interface WebhookPayload {
  event: WebhookEventType;
  queue_name: string;
  timestamp: string;
  data: Record<string, unknown>;
}

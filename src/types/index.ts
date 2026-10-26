import type { SubscriptionHandle } from "../client/types.cjs";
import type { Message, QueueConfiguration } from '../client/types.cjs';
export type { Message, QueueConfiguration, RedrivePolicy, SendMessageResponse, EnsureQueueResponse, ChangeMessageVisibilityResponse } from '../client/types.cjs';

// Type definitions for message queue API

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

export interface ReceiveMessageRequest {
  subscription?: SubscriptionHandle;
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

export interface CreateQueueRequest {
  queue_name: string;
  configuration: Partial<QueueConfiguration>;
}

export interface CreateQueueResponse {
  queue_url: string;
  queue_arn: string;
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

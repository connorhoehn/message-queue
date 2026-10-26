/** Browser-safe public wire types. No server, Node or SDK dependencies. */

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

export interface ChangeMessageVisibilityResponse {
  success: boolean;
  new_receipt_handle?: string;
}

export type QueueMessage = Pick<Message, 'message_id' | 'receipt_handle' | 'body' | 'approximate_receive_count' | 'message_group_id' | 'sequence_number'>;

export interface QueueDefinition {
  name: string;
  fifo: boolean;
  visibilityTimeoutSeconds: number;
  redrive?: { deadLetterQueue: string; maxReceiveCount: number };
}

export interface RequestOptions {
  signal?: AbortSignal;
  /** Deadline includes signing, connection, response headers and body. */
  timeoutMs?: number;
}

export interface SendOptions extends RequestOptions {
  groupId?: string;
  deduplicationId?: string;
  delaySeconds?: number;
  eventName?: string;
  schemaVersion?: number;
}

/** Queue-scoped durable incarnation. Never substitute a bare legacy group ID. */
export interface SubscriptionHandle { id: string; generation: string }
export interface QueueSubscription extends SubscriptionHandle {
  startPosition: 'earliest' | 'latest';
  cursor: number;
  committedOffset: number;
}
export interface SubscriptionHistoryOptions extends RequestOptions {
  cursor?: number;
  maxItems?: number;
  /** Pin subsequent pages to the first response's queue incarnation and high-water mark. */
  queueGeneration?: string;
  throughSequence?: number;
}
export interface SubscriptionHistoryPage {
  queueGeneration: string;
  throughSequence: number;
  cursor: number;
  pending: boolean;
  retained: number;
  expired: number;
  missingEligibilitySequences: number[];
}

export interface SubscriptionMember {
  id: string;
  token: string;
  expiresAt: number;
}

export interface ReceiveOptions extends RequestOptions {
  subscription?: SubscriptionHandle;
  max?: number;
  visibilityTimeoutSeconds?: number;
  waitSeconds?: number;
  consumerGroupId?: string;
}

export interface QueueSnapshot {
  ready: number | null;
  inFlight: number | null;
  delayed: number | null;
  visibilityTimeoutSeconds: number | null;
  fifo: boolean | null;
}

export interface MessageQueue {
  readonly backend: 'memory' | 'http';
  inspect?(queue: string, options?: RequestOptions): Promise<QueueSnapshot | null>;
  ensureQueue(def: QueueDefinition, options?: RequestOptions): Promise<void>;
  send(queue: string, body: string, options?: SendOptions): Promise<{ message_id: string }>;
  receive(queue: string, options?: ReceiveOptions): Promise<QueueMessage[]>;
  ack(queue: string, receipt: string, options?: RequestOptions): Promise<boolean>;
  extend(queue: string, receipt: string, visibilityTimeoutSeconds: number, options?: RequestOptions): Promise<ChangeMessageVisibilityResponse>;
}


/** Explicit durable APIs; ephemeral/custom MessageQueue implementations need not implement these. */
export interface SubscriptionMessageQueue extends MessageQueue {
  inventorySubscriptionHistory(queue: string, options?: SubscriptionHistoryOptions): Promise<SubscriptionHistoryPage>;
  ensureSubscription(queue: string, id: string, startPosition: 'earliest' | 'latest', options?: RequestOptions): Promise<{ subscription: QueueSubscription; created: boolean }>;
  getSubscription(queue: string, id: string, options?: RequestOptions): Promise<QueueSubscription | null>;
  removeSubscription(queue: string, subscription: SubscriptionHandle, options?: RequestOptions): Promise<void>;
  joinSubscription(queue: string, subscription: SubscriptionHandle, memberId: string, leaseSeconds?: number, options?: RequestOptions): Promise<SubscriptionMember>;
  heartbeatSubscription(queue: string, subscription: SubscriptionHandle, member: SubscriptionMember, leaseSeconds?: number, options?: RequestOptions): Promise<SubscriptionMember>;
  leaveSubscription(queue: string, subscription: SubscriptionHandle, member: SubscriptionMember, options?: RequestOptions): Promise<void>;
  commitSubscriptionOffset(queue: string, subscription: SubscriptionHandle, member: SubscriptionMember, offset: number, options?: RequestOptions): Promise<void>;
}

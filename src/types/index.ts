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
  priority?: number; // Priority level (1-10, higher = more urgent)
}

export interface QueueConfiguration {
  queue_name: string;
  visibility_timeout_seconds: number;
  message_retention_period_seconds: number;
  max_message_size_bytes: number;
  receive_wait_time_seconds: number;
  delay_seconds: number;
  max_inflight_messages: number;
  redrive_policy?: RedrivePolicy;
  fifo_queue: boolean;
  content_based_deduplication: boolean;
  deduplication_scope?: 'queue' | 'messageGroup';
  fifo_throughput_limit?: 'perQueue' | 'perMessageGroupId';
  message_schema?: object; // JSON Schema for message body validation
  queue_type?: 'standard' | 'fifo' | 'priority'; // Queue type (defaults to 'standard')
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
  priority?: number; // Priority level (1-10, default 5, higher = more urgent)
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
}

export interface ReceiveMessageRequest {
  queue_name: string;
  max_number_of_messages?: number;
  visibility_timeout?: number;
  wait_time_seconds?: number;
  attribute_names?: string[];
  message_attribute_names?: string[];
  receive_request_attempt_id?: string;
}

export interface ReceiveMessageResponse {
  messages: Message[];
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
}

export interface RedriveMessageResponse {
  messages_redriven: number;
}

export interface ReplayMessageRequest {
  queue_name: string;
  from_offset?: number;
  from_timestamp?: string; // ISO 8601 format
  target_queue_name?: string; // Optional: defaults to source queue
}

export interface ReplayMessageResponse {
  messages_replayed: number;
}

export interface WebhookSubscription {
  id: string;
  url: string;
  events: WebhookEventType[];
  enabled: boolean;
  created_at: string;
  dlq_threshold?: number; // Optional: threshold for dlq_threshold_exceeded event
  queue_depth_threshold?: number; // Optional: threshold for queue_depth_exceeded event
}

export type WebhookEventType =
  | 'dlq_threshold_exceeded'
  | 'queue_depth_exceeded'
  | 'consumer_group_rebalanced';

export interface WebhookPayload {
  event: WebhookEventType;
  queue_name: string;
  timestamp: string;
  data: Record<string, any>;
}

export interface CreateWebhookRequest {
  queue_name: string;
  url: string;
  events: WebhookEventType[];
  dlq_threshold?: number;
  queue_depth_threshold?: number;
}

export interface CreateWebhookResponse {
  webhook_id: string;
}

export interface GetWebhooksResponse {
  webhooks: WebhookSubscription[];
}

export interface DeleteWebhookRequest {
  queue_name: string;
  webhook_id: string;
}

export interface DeleteWebhookResponse {
  success: boolean;
}

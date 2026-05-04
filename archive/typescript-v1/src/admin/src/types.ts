export interface Queue {
  name: string;
  type: 'standard' | 'fifo';
  depth: number;
  in_flight: number;
  dlq_depth?: number;
  created_at: string;
}

export interface QueueAttributes {
  QueueArn: string;
  ApproximateNumberOfMessages: string;
  ApproximateNumberOfMessagesNotVisible: string;
  VisibilityTimeout: string;
  MessageRetentionPeriod: string;
  MaximumMessageSize: string;
}

export interface QueueInspection {
  total_messages: number;
  in_flight_messages: number;
  oldest_message_age_seconds: number | null;
  stuck_messages: number;
  paused: boolean;
}

export interface Message {
  message_id: string;
  receipt_handle: string;
  body: string;
  attributes: Record<string, string>;
  md5_of_body: string;
  sent_timestamp: string;
  approximate_receive_count: number;
  message_group_id?: string;
}

export interface ConsumerGroup {
  group_id: string;
  consumers: string[];
  assignments: Array<{
    consumer_id: string;
    partitions: number[];
  }>;
}

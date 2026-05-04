import type { QueueAttributes, QueueInspection, Message } from './types';

const API_BASE = '/api/v1';

export async function fetchQueues(prefix?: string): Promise<{ queues: string[] }> {
  const url = prefix ? `${API_BASE}/queues?prefix=${prefix}` : `${API_BASE}/queues`;
  const res = await fetch(url);
  if (!res.ok) throw new Error(`Failed to fetch queues: ${res.statusText}`);
  return res.json() as Promise<{ queues: string[] }>;
}

export async function fetchQueueAttributes(queueName: string): Promise<{ attributes: QueueAttributes }> {
  const res = await fetch(`${API_BASE}/queues/${queueName}/attributes`);
  if (!res.ok) throw new Error(`Failed to fetch attributes: ${res.statusText}`);
  return res.json() as Promise<{ attributes: QueueAttributes }>;
}

export async function fetchQueueInspection(queueName: string): Promise<QueueInspection> {
  const res = await fetch(`${API_BASE}/queues/${queueName}/inspect`);
  if (!res.ok) throw new Error(`Failed to inspect queue: ${res.statusText}`);
  return res.json() as Promise<QueueInspection>;
}

export async function fetchMessages(queueName: string, maxMessages = 10): Promise<{ messages: Message[] }> {
  const res = await fetch(`${API_BASE}/queues/${queueName}/messages?maxMessages=${maxMessages}`);
  if (!res.ok) throw new Error(`Failed to fetch messages: ${res.statusText}`);
  return res.json() as Promise<{ messages: Message[] }>;
}

export async function deleteQueue(queueName: string): Promise<void> {
  const res = await fetch(`${API_BASE}/queues/${queueName}`, { method: 'DELETE' });
  if (!res.ok) throw new Error(`Failed to delete queue: ${res.statusText}`);
}

export async function purgeQueue(queueName: string): Promise<void> {
  const res = await fetch(`${API_BASE}/queues/${queueName}/purge`, { method: 'POST' });
  if (!res.ok) throw new Error(`Failed to purge queue: ${res.statusText}`);
}

export async function deleteMessage(queueName: string, receiptHandle: string): Promise<void> {
  const res = await fetch(`${API_BASE}/queues/${queueName}/messages/${receiptHandle}`, { method: 'DELETE' });
  if (!res.ok) throw new Error(`Failed to delete message: ${res.statusText}`);
}

export async function redriveMessages(
  sourceQueue: string,
  targetQueue: string,
  maxMessages?: number
): Promise<{ messages_redriven: number }> {
  const res = await fetch(`${API_BASE}/queues/${sourceQueue}/redrive`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      target_queue_name: targetQueue,
      max_messages: maxMessages,
    }),
  });
  if (!res.ok) throw new Error(`Failed to redrive messages: ${res.statusText}`);
  return res.json() as Promise<{ messages_redriven: number }>;
}

export async function fetchConsumerGroup(groupId: string): Promise<{
  consumers: string[];
  assignments: Array<{ consumer_id: string; partitions: number[] }>;
}> {
  const res = await fetch(`${API_BASE}/consumer-groups/${groupId}`);
  if (!res.ok) throw new Error(`Failed to fetch consumer group: ${res.statusText}`);
  return res.json() as Promise<{ consumers: string[]; assignments: Array<{ consumer_id: string; partitions: number[] }> }>;
}

export async function fetchConsumerGroupOffsets(groupId: string): Promise<{ offsets: Record<string, number> }> {
  const res = await fetch(`${API_BASE}/consumer-groups/${groupId}/offsets`);
  if (!res.ok) throw new Error(`Failed to fetch offsets: ${res.statusText}`);
  return res.json() as Promise<{ offsets: Record<string, number> }>;
}

export async function fetchMetrics(): Promise<string> {
  const res = await fetch('/metrics');
  if (!res.ok) throw new Error(`Failed to fetch metrics: ${res.statusText}`);
  return res.text();
}

export async function createQueue(config: {
  queue_name: string;
  configuration: {
    fifo_queue: boolean;
    visibility_timeout_seconds: number;
    message_retention_period_seconds: number;
    delay_seconds: number;
    max_message_size_bytes: number;
  };
}): Promise<{ queue_url: string; queue_arn: string }> {
  const res = await fetch(`${API_BASE}/queues`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(config),
  });
  if (!res.ok) {
    const error = await res.text();
    throw new Error(`Failed to create queue: ${error}`);
  }
  return res.json() as Promise<{ queue_url: string; queue_arn: string }>;
}

export async function setQueueAttributes(
  queueName: string,
  attributes: Partial<QueueAttributes>
): Promise<{ success: boolean }> {
  const res = await fetch(`${API_BASE}/queues/${queueName}/attributes`, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(attributes),
  });
  if (!res.ok) {
    const error = await res.text();
    throw new Error(`Failed to set queue attributes: ${error}`);
  }
  return res.json();
}

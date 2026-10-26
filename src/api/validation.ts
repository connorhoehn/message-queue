// Request validation middleware and helpers

import { isValidQueueName } from '../queue-name.js';
const IDEMPOTENCY_KEY_REGEX = /^[A-Za-z0-9._:=-]{1,128}$/;
const MAX_MESSAGE_SIZE = 262144; // 256 KB
const MIN_BATCH_SIZE = 1;
const MAX_BATCH_SIZE = 10;
const MIN_VISIBILITY_TIMEOUT = 0;
const MAX_VISIBILITY_TIMEOUT = 43200; // 12 hours
const MIN_DELAY_SECONDS = 0;
const MAX_DELAY_SECONDS = 900; // 15 minutes
const MIN_RETENTION_PERIOD = 60; // 1 minute
const MAX_RETENTION_PERIOD = 1209600; // 14 days

export interface ValidationError {
  field: string;
  message: string;
}

export class ValidationException extends Error {
  constructor(
    public errors: ValidationError[]
  ) {
    super('Validation failed');
    this.name = 'ValidationException';
  }
}

export function validateQueueName(queueName: string): void {
  if (!queueName) {
    throw new ValidationException([{ field: 'queue_name', message: 'queue_name is required' }]);
  }

  if (!isValidQueueName(queueName)) {
    throw new ValidationException([
      {
        field: 'queue_name',
        message: 'queue_name must be 1-80 alphanumeric characters, hyphens, or underscores, with an optional .fifo suffix included in that limit',
      },
    ]);
  }
}

export function validateIdempotencyKey(key: string): void {
  if (!IDEMPOTENCY_KEY_REGEX.test(key)) {
    throw new ValidationException([
      {
        field: 'idempotency_key',
        message:
          'idempotency_key must be 1-128 characters of [A-Za-z0-9._:=-]',
      },
    ]);
  }
}

export function validateMessageBody(body: string, maxSize = MAX_MESSAGE_SIZE): void {
  if (body === undefined || body === null) {
    throw new ValidationException([{ field: 'message_body', message: 'message_body is required' }]);
  }

  const size = Buffer.byteLength(body, 'utf8');
  if (size > maxSize) {
    throw new ValidationException([
      {
        field: 'message_body',
        message: `message_body exceeds maximum size of ${maxSize} bytes (got ${size})`,
      },
    ]);
  }
}

export function validateBatchSize(entries: unknown[]): void {
  if (!Array.isArray(entries)) {
    throw new ValidationException([{ field: 'entries', message: 'entries must be an array' }]);
  }

  if (entries.length < MIN_BATCH_SIZE || entries.length > MAX_BATCH_SIZE) {
    throw new ValidationException([
      {
        field: 'entries',
        message: `entries must contain between ${MIN_BATCH_SIZE} and ${MAX_BATCH_SIZE} items`,
      },
    ]);
  }
}

export function validateVisibilityTimeout(timeout: number): void {
  if (typeof timeout !== 'number' || isNaN(timeout)) {
    throw new ValidationException([
      { field: 'visibility_timeout', message: 'visibility_timeout must be a number' },
    ]);
  }

  if (timeout < MIN_VISIBILITY_TIMEOUT || timeout > MAX_VISIBILITY_TIMEOUT) {
    throw new ValidationException([
      {
        field: 'visibility_timeout',
        message: `visibility_timeout must be between ${MIN_VISIBILITY_TIMEOUT} and ${MAX_VISIBILITY_TIMEOUT} seconds`,
      },
    ]);
  }
}

export function validateDelaySeconds(delay: number): void {
  if (typeof delay !== 'number' || isNaN(delay)) {
    throw new ValidationException([
      { field: 'delay_seconds', message: 'delay_seconds must be a number' },
    ]);
  }

  if (delay < MIN_DELAY_SECONDS || delay > MAX_DELAY_SECONDS) {
    throw new ValidationException([
      {
        field: 'delay_seconds',
        message: `delay_seconds must be between ${MIN_DELAY_SECONDS} and ${MAX_DELAY_SECONDS} seconds`,
      },
    ]);
  }
}

export function validateRetentionPeriod(retention: number): void {
  if (typeof retention !== 'number' || isNaN(retention)) {
    throw new ValidationException([
      { field: 'message_retention_period_seconds', message: 'retention period must be a number' },
    ]);
  }

  if (retention < MIN_RETENTION_PERIOD || retention > MAX_RETENTION_PERIOD) {
    throw new ValidationException([
      {
        field: 'message_retention_period_seconds',
        message: `retention period must be between ${MIN_RETENTION_PERIOD} and ${MAX_RETENTION_PERIOD} seconds`,
      },
    ]);
  }
}

export function validateMaxMessages(maxMessages: number): void {
  if (typeof maxMessages !== 'number' || isNaN(maxMessages)) {
    throw new ValidationException([
      { field: 'max_number_of_messages', message: 'max_number_of_messages must be a number' },
    ]);
  }

  if (maxMessages < 1 || maxMessages > 10) {
    throw new ValidationException([
      {
        field: 'max_number_of_messages',
        message: 'max_number_of_messages must be between 1 and 10',
      },
    ]);
  }
}

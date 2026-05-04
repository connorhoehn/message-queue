// Unit tests for request validation

import { describe, it, expect } from '@jest/globals';
import {
  validateQueueName,
  validateMessageBody,
  validateBatchSize,
  validateVisibilityTimeout,
  validateDelaySeconds,
  validateRetentionPeriod,
  validateMaxMessages,
  ValidationException,
} from './validation.js';

describe('validation', () => {
  describe('validateQueueName', () => {
    it('should accept valid queue names', () => {
      expect(() => validateQueueName('my-queue')).not.toThrow();
      expect(() => validateQueueName('queue_123')).not.toThrow();
      expect(() => validateQueueName('Queue-Name-1')).not.toThrow();
      expect(() => validateQueueName('a')).not.toThrow();
      expect(() => validateQueueName('a'.repeat(80))).not.toThrow();
    });

    it('should reject empty queue name', () => {
      expect(() => validateQueueName('')).toThrow(ValidationException);
    });

    it('should reject queue name with invalid characters', () => {
      expect(() => validateQueueName('queue@name')).toThrow(ValidationException);
      expect(() => validateQueueName('queue name')).toThrow(ValidationException);
      expect(() => validateQueueName('queue.name')).toThrow(ValidationException);
    });

    it('should reject queue name exceeding 80 characters', () => {
      expect(() => validateQueueName('a'.repeat(81))).toThrow(ValidationException);
    });
  });

  describe('validateMessageBody', () => {
    it('should accept valid message body', () => {
      expect(() => validateMessageBody('Hello')).not.toThrow();
      expect(() => validateMessageBody('')).not.toThrow();
      expect(() => validateMessageBody('a'.repeat(262144))).not.toThrow();
    });

    it('should reject undefined or null body', () => {
      expect(() => validateMessageBody(undefined as unknown as string)).toThrow(ValidationException);
      expect(() => validateMessageBody(null as unknown as string)).toThrow(ValidationException);
    });

    it('should reject body exceeding max size', () => {
      const oversized = 'a'.repeat(262145);
      expect(() => validateMessageBody(oversized)).toThrow(ValidationException);
      try {
        validateMessageBody(oversized);
      } catch (err) {
        expect(err).toBeInstanceOf(ValidationException);
        expect((err as ValidationException).errors[0].message).toMatch(/exceeds maximum size/);
      }
    });

    it('should respect custom max size', () => {
      const body = 'a'.repeat(100);
      expect(() => validateMessageBody(body, 50)).toThrow(ValidationException);
      expect(() => validateMessageBody(body, 200)).not.toThrow();
    });
  });

  describe('validateBatchSize', () => {
    it('should accept valid batch sizes', () => {
      expect(() => validateBatchSize([1])).not.toThrow();
      expect(() => validateBatchSize([1, 2, 3])).not.toThrow();
      expect(() => validateBatchSize(new Array(10))).not.toThrow();
    });

    it('should reject non-array', () => {
      expect(() => validateBatchSize('not-array' as unknown as unknown[])).toThrow(ValidationException);
      expect(() => validateBatchSize(null as unknown as unknown[])).toThrow(ValidationException);
    });

    it('should reject empty batch', () => {
      expect(() => validateBatchSize([])).toThrow(ValidationException);
    });

    it('should reject batch exceeding max size', () => {
      expect(() => validateBatchSize(new Array(11))).toThrow(ValidationException);
    });
  });

  describe('validateVisibilityTimeout', () => {
    it('should accept valid visibility timeout', () => {
      expect(() => validateVisibilityTimeout(0)).not.toThrow();
      expect(() => validateVisibilityTimeout(30)).not.toThrow();
      expect(() => validateVisibilityTimeout(43200)).not.toThrow();
    });

    it('should reject non-number', () => {
      expect(() => validateVisibilityTimeout('30' as unknown as number)).toThrow(ValidationException);
      expect(() => validateVisibilityTimeout(NaN)).toThrow(ValidationException);
    });

    it('should reject timeout below minimum', () => {
      expect(() => validateVisibilityTimeout(-1)).toThrow(ValidationException);
    });

    it('should reject timeout exceeding maximum', () => {
      expect(() => validateVisibilityTimeout(43201)).toThrow(ValidationException);
    });
  });

  describe('validateDelaySeconds', () => {
    it('should accept valid delay', () => {
      expect(() => validateDelaySeconds(0)).not.toThrow();
      expect(() => validateDelaySeconds(60)).not.toThrow();
      expect(() => validateDelaySeconds(900)).not.toThrow();
    });

    it('should reject non-number', () => {
      expect(() => validateDelaySeconds('60' as unknown as number)).toThrow(ValidationException);
      expect(() => validateDelaySeconds(NaN)).toThrow(ValidationException);
    });

    it('should reject delay below minimum', () => {
      expect(() => validateDelaySeconds(-1)).toThrow(ValidationException);
    });

    it('should reject delay exceeding maximum', () => {
      expect(() => validateDelaySeconds(901)).toThrow(ValidationException);
    });
  });

  describe('validateRetentionPeriod', () => {
    it('should accept valid retention period', () => {
      expect(() => validateRetentionPeriod(60)).not.toThrow();
      expect(() => validateRetentionPeriod(3600)).not.toThrow();
      expect(() => validateRetentionPeriod(1209600)).not.toThrow();
    });

    it('should reject non-number', () => {
      expect(() => validateRetentionPeriod('3600' as unknown as number)).toThrow(ValidationException);
      expect(() => validateRetentionPeriod(NaN)).toThrow(ValidationException);
    });

    it('should reject retention below minimum', () => {
      expect(() => validateRetentionPeriod(59)).toThrow(ValidationException);
    });

    it('should reject retention exceeding maximum', () => {
      expect(() => validateRetentionPeriod(1209601)).toThrow(ValidationException);
    });
  });

  describe('validateMaxMessages', () => {
    it('should accept valid max messages', () => {
      expect(() => validateMaxMessages(1)).not.toThrow();
      expect(() => validateMaxMessages(5)).not.toThrow();
      expect(() => validateMaxMessages(10)).not.toThrow();
    });

    it('should reject non-number', () => {
      expect(() => validateMaxMessages('5' as unknown as number)).toThrow(ValidationException);
      expect(() => validateMaxMessages(NaN)).toThrow(ValidationException);
    });

    it('should reject value below minimum', () => {
      expect(() => validateMaxMessages(0)).toThrow(ValidationException);
    });

    it('should reject value exceeding maximum', () => {
      expect(() => validateMaxMessages(11)).toThrow(ValidationException);
    });
  });
});

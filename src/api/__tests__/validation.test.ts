import {
  validateQueueName,
  validateMessageBody,
  validateBatchSize,
  validateVisibilityTimeout,
  validateDelaySeconds,
  validateRetentionPeriod,
  validateMaxMessages,
  validateIdempotencyKey,
  ValidationException,
} from '../validation.js';

describe('validation', () => {
  describe('validateQueueName', () => {
    it('should accept valid queue names', () => {
      expect(() => validateQueueName('test-queue')).not.toThrow();
      expect(() => validateQueueName('queue_123')).not.toThrow();
      expect(() => validateQueueName('MyQueue')).not.toThrow();
      expect(() => validateQueueName('a')).not.toThrow();
      expect(() => validateQueueName('test-queue-fifo')).not.toThrow();
      expect(() => validateQueueName('test-queue.fifo')).not.toThrow();
      expect(() => validateQueueName('a'.repeat(75) + '.fifo')).not.toThrow();
    });

    it('should reject empty queue name', () => {
      expect(() => validateQueueName('')).toThrow(ValidationException);
      try {
        validateQueueName('');
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('required');
      }
    });

    it('should reject queue name with special characters', () => {
      expect(() => validateQueueName('test queue')).toThrow(ValidationException);
      expect(() => validateQueueName('test@queue')).toThrow(ValidationException);
      expect(() => validateQueueName('test/queue')).toThrow(ValidationException);
      expect(() => validateQueueName('test.other')).toThrow(ValidationException);
      expect(() => validateQueueName('.fifo')).toThrow(ValidationException);
      expect(() => validateQueueName('a'.repeat(76) + '.fifo')).toThrow(ValidationException);
    });

    it('should reject queue name longer than 80 characters', () => {
      const longName = 'a'.repeat(81);
      expect(() => validateQueueName(longName)).toThrow(ValidationException);
      try {
        validateQueueName(longName);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('1-80 alphanumeric');
      }
    });
  });

  describe('validateMessageBody', () => {
    it('should accept valid message bodies', () => {
      expect(() => validateMessageBody('test message')).not.toThrow();
      expect(() => validateMessageBody('')).not.toThrow();
      expect(() => validateMessageBody(JSON.stringify({ data: 'test' }))).not.toThrow();
    });

    it('should reject undefined or null message body', () => {
      expect(() => validateMessageBody(undefined as any)).toThrow(ValidationException);
      expect(() => validateMessageBody(null as any)).toThrow(ValidationException);
      try {
        validateMessageBody(undefined as any);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('required');
      }
    });

    it('should reject message body exceeding max size', () => {
      const largeBody = 'a'.repeat(262145); // 256KB + 1
      expect(() => validateMessageBody(largeBody)).toThrow(ValidationException);
      try {
        validateMessageBody(largeBody);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('exceeds maximum size');
      }
    });

    it('should accept message body at max size', () => {
      const maxBody = 'a'.repeat(262144); // Exactly 256KB
      expect(() => validateMessageBody(maxBody)).not.toThrow();
    });

    it('should respect custom max size parameter', () => {
      const body = 'a'.repeat(100);
      expect(() => validateMessageBody(body, 50)).toThrow(ValidationException);
      expect(() => validateMessageBody(body, 150)).not.toThrow();
    });
  });

  describe('validateBatchSize', () => {
    it('should accept valid batch sizes', () => {
      expect(() => validateBatchSize([1])).not.toThrow();
      expect(() => validateBatchSize([1, 2, 3])).not.toThrow();
      expect(() => validateBatchSize(new Array(10).fill(1))).not.toThrow();
    });

    it('should reject non-array input', () => {
      expect(() => validateBatchSize({} as any)).toThrow(ValidationException);
      expect(() => validateBatchSize('test' as any)).toThrow(ValidationException);
      try {
        validateBatchSize({} as any);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('must be an array');
      }
    });

    it('should reject empty batch', () => {
      expect(() => validateBatchSize([])).toThrow(ValidationException);
      try {
        validateBatchSize([]);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('between 1 and 10');
      }
    });

    it('should reject batch larger than 10 items', () => {
      expect(() => validateBatchSize(new Array(11).fill(1))).toThrow(ValidationException);
      try {
        validateBatchSize(new Array(11).fill(1));
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('between 1 and 10');
      }
    });
  });

  describe('validateVisibilityTimeout', () => {
    it('should accept valid visibility timeouts', () => {
      expect(() => validateVisibilityTimeout(0)).not.toThrow();
      expect(() => validateVisibilityTimeout(30)).not.toThrow();
      expect(() => validateVisibilityTimeout(43200)).not.toThrow();
    });

    it('should reject non-numeric values', () => {
      expect(() => validateVisibilityTimeout('30' as any)).toThrow(ValidationException);
      expect(() => validateVisibilityTimeout(NaN)).toThrow(ValidationException);
      expect(() => validateVisibilityTimeout(undefined as any)).toThrow(ValidationException);
    });

    it('should reject negative timeout', () => {
      expect(() => validateVisibilityTimeout(-1)).toThrow(ValidationException);
      try {
        validateVisibilityTimeout(-1);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('between 0 and 43200');
      }
    });

    it('should reject timeout exceeding max', () => {
      expect(() => validateVisibilityTimeout(43201)).toThrow(ValidationException);
      try {
        validateVisibilityTimeout(43201);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('between 0 and 43200');
      }
    });
  });

  describe('validateDelaySeconds', () => {
    it('should accept valid delay values', () => {
      expect(() => validateDelaySeconds(0)).not.toThrow();
      expect(() => validateDelaySeconds(60)).not.toThrow();
      expect(() => validateDelaySeconds(900)).not.toThrow();
    });

    it('should reject non-numeric values', () => {
      expect(() => validateDelaySeconds('60' as any)).toThrow(ValidationException);
      expect(() => validateDelaySeconds(NaN)).toThrow(ValidationException);
    });

    it('should reject negative delay', () => {
      expect(() => validateDelaySeconds(-1)).toThrow(ValidationException);
      try {
        validateDelaySeconds(-1);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('between 0 and 900');
      }
    });

    it('should reject delay exceeding 15 minutes', () => {
      expect(() => validateDelaySeconds(901)).toThrow(ValidationException);
      try {
        validateDelaySeconds(901);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('between 0 and 900');
      }
    });
  });

  describe('validateRetentionPeriod', () => {
    it('should accept valid retention periods', () => {
      expect(() => validateRetentionPeriod(60)).not.toThrow();
      expect(() => validateRetentionPeriod(345600)).not.toThrow();
      expect(() => validateRetentionPeriod(1209600)).not.toThrow();
    });

    it('should reject non-numeric values', () => {
      expect(() => validateRetentionPeriod('345600' as any)).toThrow(ValidationException);
      expect(() => validateRetentionPeriod(NaN)).toThrow(ValidationException);
    });

    it('should reject retention period below 1 minute', () => {
      expect(() => validateRetentionPeriod(59)).toThrow(ValidationException);
      try {
        validateRetentionPeriod(59);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('between 60 and 1209600');
      }
    });

    it('should reject retention period exceeding 14 days', () => {
      expect(() => validateRetentionPeriod(1209601)).toThrow(ValidationException);
      try {
        validateRetentionPeriod(1209601);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('between 60 and 1209600');
      }
    });
  });

  describe('validateMaxMessages', () => {
    it('should accept valid max messages values', () => {
      expect(() => validateMaxMessages(1)).not.toThrow();
      expect(() => validateMaxMessages(5)).not.toThrow();
      expect(() => validateMaxMessages(10)).not.toThrow();
    });

    it('should reject non-numeric values', () => {
      expect(() => validateMaxMessages('5' as any)).toThrow(ValidationException);
      expect(() => validateMaxMessages(NaN)).toThrow(ValidationException);
    });

    it('should reject zero or negative values', () => {
      expect(() => validateMaxMessages(0)).toThrow(ValidationException);
      expect(() => validateMaxMessages(-1)).toThrow(ValidationException);
      try {
        validateMaxMessages(0);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('between 1 and 10');
      }
    });

    it('should reject values exceeding 10', () => {
      expect(() => validateMaxMessages(11)).toThrow(ValidationException);
      try {
        validateMaxMessages(11);
      } catch (error) {
        expect((error as ValidationException).errors[0].message).toContain('between 1 and 10');
      }
    });
  });

  describe('validateIdempotencyKey', () => {
    it('accepts valid idempotency keys', () => {
      expect(() => validateIdempotencyKey('abc-123')).not.toThrow();
      expect(() => validateIdempotencyKey('audit_2026-05-17.A')).not.toThrow();
      expect(() => validateIdempotencyKey('a')).not.toThrow();
      expect(() => validateIdempotencyKey('A'.repeat(128))).not.toThrow();
      expect(() => validateIdempotencyKey('client=1:run=42')).not.toThrow();
    });

    it('rejects empty key', () => {
      expect(() => validateIdempotencyKey('')).toThrow(ValidationException);
    });

    it('rejects keys longer than 128 chars', () => {
      expect(() => validateIdempotencyKey('a'.repeat(129))).toThrow(
        ValidationException,
      );
    });

    it('rejects unsupported characters', () => {
      expect(() => validateIdempotencyKey('key with space')).toThrow(
        ValidationException,
      );
      expect(() => validateIdempotencyKey('key/with/slash')).toThrow(
        ValidationException,
      );
      expect(() => validateIdempotencyKey('emoji-🔥')).toThrow(
        ValidationException,
      );
    });
  });

  describe('ValidationException', () => {
    it('should contain error details', () => {
      try {
        validateQueueName('');
      } catch (error) {
        expect(error).toBeInstanceOf(ValidationException);
        expect((error as ValidationException).errors).toHaveLength(1);
        expect((error as ValidationException).errors[0].field).toBe('queue_name');
        expect((error as ValidationException).errors[0].message).toContain('required');
      }
    });

    it('should have correct name property', () => {
      const exception = new ValidationException([{ field: 'test', message: 'test error' }]);
      expect(exception.name).toBe('ValidationException');
      expect(exception.message).toBe('Validation failed');
    });
  });
});

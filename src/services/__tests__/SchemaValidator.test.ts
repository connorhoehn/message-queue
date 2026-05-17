// Unit tests for SchemaValidator service

import { SchemaValidator } from '../SchemaValidator.js';

describe('SchemaValidator', () => {
  let validator: SchemaValidator;

  beforeEach(() => {
    validator = new SchemaValidator();
  });

  it('should set schema for a queue with valid JSON Schema', () => {
    const schema = {
      type: 'object',
      properties: {
        name: { type: 'string' },
        age: { type: 'number' },
      },
      required: ['name'],
    };

    expect(() => {
      validator.setSchema('test-queue', schema);
    }).not.toThrow();

    expect(validator.hasSchema('test-queue')).toBe(true);
  });

  it('should throw error when setting invalid JSON Schema', () => {
    const invalidSchema = {
      type: 'invalid-type', // Invalid type
    };

    expect(() => {
      validator.setSchema('test-queue', invalidSchema);
    }).toThrow(/Invalid JSON Schema/);

    // Schema should not be set after error
    expect(validator.hasSchema('test-queue')).toBe(false);
  });

  it('should clear schema for a queue', () => {
    const schema = {
      type: 'object',
      properties: {
        name: { type: 'string' },
      },
    };

    validator.setSchema('test-queue', schema);
    expect(validator.hasSchema('test-queue')).toBe(true);

    validator.clearSchema('test-queue');
    expect(validator.hasSchema('test-queue')).toBe(false);
  });

  it('should return null for unconfigured queue schema', () => {
    const result = validator.getSchema('nonexistent-queue');
    expect(result).toBeNull();
  });

  it('should return schema object for configured queue', () => {
    const schema = {
      type: 'object',
      properties: {
        name: { type: 'string' },
      },
      required: ['name'],
    };

    validator.setSchema('test-queue', schema);
    const retrieved = validator.getSchema('test-queue');

    expect(retrieved).toBeTruthy();
    expect(retrieved).toHaveProperty('type', 'object');
  });

  it('should return valid:true when no schema configured', () => {
    const result = validator.validate('no-schema-queue', '{"any": "data"}');
    expect(result.valid).toBe(true);
  });

  it('should return valid:false for invalid JSON body when schema is configured', () => {
    const schema = {
      type: 'object',
      properties: {
        name: { type: 'string' },
      },
    };

    validator.setSchema('test-queue', schema);
    const result = validator.validate('test-queue', 'not valid json{');

    expect(result.valid).toBe(false);
    expect(result.errors).toBeDefined();
    expect(result.errors?.[0]).toContain('valid JSON');
  });

  it('should return valid:false when message fails schema validation', () => {
    const schema = {
      type: 'object',
      properties: {
        name: { type: 'string' },
        age: { type: 'number' },
      },
      required: ['name', 'age'],
    };

    validator.setSchema('test-queue', schema);

    // Missing required field 'age'
    const result = validator.validate('test-queue', JSON.stringify({ name: 'Alice' }));

    expect(result.valid).toBe(false);
    expect(result.errors).toBeDefined();
    expect(result.errors!.length).toBeGreaterThan(0);
  });

  it('should include error paths in validation error messages', () => {
    const schema = {
      type: 'object',
      properties: {
        user: {
          type: 'object',
          properties: {
            email: { type: 'string', format: 'email' },
          },
          required: ['email'],
        },
      },
      required: ['user'],
    };

    validator.setSchema('test-queue', schema);

    // Invalid nested structure
    const result = validator.validate('test-queue', JSON.stringify({ user: {} }));

    expect(result.valid).toBe(false);
    expect(result.errors).toBeDefined();
    expect(result.errors!.some((err) => err.includes('/user'))).toBe(true);
  });

  it('should validate successfully when message matches schema', () => {
    const schema = {
      type: 'object',
      properties: {
        name: { type: 'string' },
        age: { type: 'number' },
      },
      required: ['name', 'age'],
    };

    validator.setSchema('test-queue', schema);

    const result = validator.validate(
      'test-queue',
      JSON.stringify({ name: 'Alice', age: 30 })
    );

    expect(result.valid).toBe(true);
    expect(result.errors).toBeUndefined();
  });

  it('should correctly report hasSchema for configured and unconfigured queues', () => {
    const schema = {
      type: 'object',
      properties: {
        name: { type: 'string' },
      },
    };

    // No schema initially
    expect(validator.hasSchema('test-queue')).toBe(false);

    // Set schema
    validator.setSchema('test-queue', schema);
    expect(validator.hasSchema('test-queue')).toBe(true);

    // Other queues still have no schema
    expect(validator.hasSchema('other-queue')).toBe(false);

    // Clear schema
    validator.clearSchema('test-queue');
    expect(validator.hasSchema('test-queue')).toBe(false);
  });

  it('should handle multiple queues with different schemas', () => {
    const schema1 = {
      type: 'object',
      properties: {
        name: { type: 'string' },
      },
      required: ['name'],
    };

    const schema2 = {
      type: 'object',
      properties: {
        count: { type: 'number' },
      },
      required: ['count'],
    };

    validator.setSchema('queue1', schema1);
    validator.setSchema('queue2', schema2);

    // Valid for queue1, invalid for queue2
    const msg1 = JSON.stringify({ name: 'test' });
    expect(validator.validate('queue1', msg1).valid).toBe(true);
    expect(validator.validate('queue2', msg1).valid).toBe(false);

    // Invalid for queue1, valid for queue2
    const msg2 = JSON.stringify({ count: 42 });
    expect(validator.validate('queue1', msg2).valid).toBe(false);
    expect(validator.validate('queue2', msg2).valid).toBe(true);
  });

  it('should support JSON Schema format validation (e.g., email)', () => {
    const schema = {
      type: 'object',
      properties: {
        email: { type: 'string', format: 'email' },
      },
      required: ['email'],
    };

    validator.setSchema('test-queue', schema);

    // Valid email
    const validResult = validator.validate('test-queue', JSON.stringify({ email: 'test@example.com' }));
    expect(validResult.valid).toBe(true);

    // Invalid email format
    const invalidResult = validator.validate('test-queue', JSON.stringify({ email: 'not-an-email' }));
    expect(invalidResult.valid).toBe(false);
    expect(invalidResult.errors).toBeDefined();
  });

  // validateEvent — Phase 5 (publish-side) + Phase 21-c (receive-side).
  // Accepts either a JSON-encoded string (publish path) or an already-
  // deserialized payload (receive path). Both inputs must validate
  // against the same schema with the same result.
  describe('validateEvent', () => {
    const schema = {
      type: 'object',
      properties: {
        orderId: { type: 'string' },
        amount: { type: 'number' },
      },
      required: ['orderId', 'amount'],
    };

    it('validates a JSON-encoded string body (publish-side)', () => {
      const result = validator.validateEvent(
        'order.created',
        1,
        schema,
        JSON.stringify({ orderId: 'o1', amount: 42 }),
      );
      expect(result.valid).toBe(true);
      expect(result.errors).toBeUndefined();
    });

    it('validates an already-parsed payload object (receive-side)', () => {
      const result = validator.validateEvent(
        'order.created',
        1,
        schema,
        { orderId: 'o1', amount: 42 },
      );
      expect(result.valid).toBe(true);
      expect(result.errors).toBeUndefined();
    });

    it('reports invalid when an already-parsed payload fails the schema', () => {
      const result = validator.validateEvent(
        'order.created',
        1,
        schema,
        { orderId: 'o1' }, // missing required `amount`
      );
      expect(result.valid).toBe(false);
      expect(result.errors).toBeDefined();
      expect(result.errors!.length).toBeGreaterThan(0);
    });

    it('reports invalid-JSON only for malformed string input, not for objects', () => {
      const stringResult = validator.validateEvent('order.created', 1, schema, 'not json{');
      expect(stringResult.valid).toBe(false);
      expect(stringResult.errors?.[0]?.message).toMatch(/valid JSON/);

      // Objects skip the JSON.parse path entirely.
      const objectResult = validator.validateEvent('order.created', 1, schema, { orderId: 'o1', amount: 42 });
      expect(objectResult.valid).toBe(true);
    });
  });
});

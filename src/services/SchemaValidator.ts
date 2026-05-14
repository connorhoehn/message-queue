// Message schema validation using JSON Schema

import Ajv, { type ValidateFunction } from 'ajv';
import addFormats from 'ajv-formats';
import logger from '../logger.js';

export class SchemaValidator {
  private readonly ajv: Ajv;
  private readonly compiledSchemas: Map<string, ValidateFunction> = new Map();

  constructor() {
    this.ajv = new Ajv({
      allErrors: true,
      verbose: true,
    });
    addFormats(this.ajv);
  }

  /**
   * Set schema for a queue.
   */
  setSchema(queueName: string, schema: object): void {
    try {
      const validate = this.ajv.compile(schema);
      this.compiledSchemas.set(queueName, validate);
      logger.info({ queueName }, 'Message schema configured');
    } catch (err) {
      logger.error({ queueName, err }, 'Failed to compile schema');
      throw new Error(`Invalid JSON Schema: ${(err as Error).message}`);
    }
  }

  /**
   * Remove schema for a queue.
   */
  clearSchema(queueName: string): void {
    this.compiledSchemas.delete(queueName);
    logger.info({ queueName }, 'Message schema cleared');
  }

  /**
   * Get schema for a queue, or null if not configured.
   */
  getSchema(queueName: string): object | null {
    const validate = this.compiledSchemas.get(queueName);
    return validate ? validate.schema : null;
  }

  /**
   * Validate message body against queue schema.
   * Returns validation result with errors if invalid.
   */
  validate(queueName: string, messageBody: string): { valid: boolean; errors?: string[] } {
    const validate = this.compiledSchemas.get(queueName);
    if (!validate) {
      // No schema configured - allow all
      return { valid: true };
    }

    let parsedBody: unknown;
    try {
      parsedBody = JSON.parse(messageBody);
    } catch (err) {
      return {
        valid: false,
        errors: ['Message body must be valid JSON when schema validation is enabled'],
      };
    }

    const valid = validate(parsedBody);
    if (!valid) {
      const errors = validate.errors?.map((err) => {
        const path = err.instancePath || '/';
        return `${path}: ${err.message}`;
      }) || ['Validation failed'];

      logger.warn({ queueName, errors }, 'Schema validation failed');
      return { valid: false, errors };
    }

    return { valid: true };
  }

  /**
   * Check if schema is configured for a queue.
   */
  hasSchema(queueName: string): boolean {
    return this.compiledSchemas.has(queueName);
  }

  /**
   * Phase 5 (wave3-mq-7) — event-name + version keyed validation, used
   * by the publish path against schemas fetched from event-catalog.
   *
   * Compiles and caches the schema on first use (cache key
   * `<eventName>@<version>`); subsequent calls hit the cache. Separate
   * from the queue-keyed `setSchema/validate` API so the two coexist.
   */
  validateEvent(
    eventName: string,
    version: number,
    schema: object,
    messageBody: string,
  ): { valid: boolean; errors?: Array<{ path: string; message: string }> } {
    const key = `event:${eventName}@${version}`;
    let validate = this.compiledSchemas.get(key);
    if (!validate) {
      try {
        validate = this.ajv.compile(schema);
        this.compiledSchemas.set(key, validate);
      } catch (err) {
        logger.error({ eventName, version, err }, 'Failed to compile event schema');
        return {
          valid: false,
          errors: [{ path: '/', message: `invalid schema: ${(err as Error).message}` }],
        };
      }
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(messageBody);
    } catch {
      return {
        valid: false,
        errors: [{ path: '/', message: 'message_body must be valid JSON when schema validation is enabled' }],
      };
    }

    const valid = validate(parsed);
    if (valid) return { valid: true };
    const errors = (validate.errors ?? []).map((err) => ({
      path: err.instancePath || '/',
      message: err.message ?? 'validation failed',
    }));
    return { valid: false, errors: errors.length ? errors : [{ path: '/', message: 'validation failed' }] };
  }
}

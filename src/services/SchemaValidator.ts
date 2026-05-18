// Message schema validation backed by DC InMemorySchemaRegistry + JsonSchemaValidator
//
// wave19-d1: schema registry now backed by DC InMemorySchemaRegistry for
// queue-name-keyed schema storage.  Validation is performed by DC's
// JsonSchemaValidator augmented with ajv-formats so that JSON-Schema
// format keywords (e.g. "email", "date-time") work correctly.
//
// The public interface (setSchema / clearSchema / getSchema / hasSchema /
// validate / validateEvent) is identical to the pre-wave19 version so all
// callers — QueueInstance, SchemaCatalogClient, tests — continue to work
// unchanged.

import { InMemorySchemaRegistry, JsonSchemaValidator } from 'distributed-core/messaging-queue';
import type { Schema, SchemaHandle } from 'distributed-core/messaging-queue';
import { Ajv } from 'ajv';
import addFormatsPkg, { type FormatsPlugin } from 'ajv-formats';

// ajv-formats v3 is CJS-shipped; under Node16 ESM resolution the default
// import resolves to the module namespace, so unwrap `.default` when present.
const addFormats = ((addFormatsPkg as unknown as { default?: FormatsPlugin }).default ?? addFormatsPkg) as FormatsPlugin;
import logger from '../logger.js';

/**
 * Build a `JsonSchemaValidator`-compatible Ajv instance with `ajv-formats`
 * loaded.  DC's `JsonSchemaValidator` uses a bare Ajv instance internally
 * (no formats), so we maintain a separate, format-aware Ajv instance for
 * `validate()` calls that need format keywords.
 */
function buildFormatsAjv(): Ajv {
  const ajv = new Ajv({ allErrors: true, verbose: true });
  addFormats(ajv);
  return ajv;
}

export class SchemaValidator {
  /**
   * DC schema registry: stores per-queue schemas under the "queue" name
   * namespace, auto-versioned.  Provides the structured registry API
   * (register / get / versions) backed by an in-memory Map.
   */
  private readonly registry: InMemorySchemaRegistry;

  /**
   * DC schema validator used for structural validation (type, required,
   * properties, enum, …).
   */
  private readonly dcValidator: JsonSchemaValidator;

  /**
   * Format-aware Ajv instance used in the `validate()` and `validateEvent()`
   * hot paths so that JSON-Schema format keywords such as "email" and
   * "date-time" are enforced.  Kept separate because DC's JsonSchemaValidator
   * loads a bare Ajv without formats.
   */
  private readonly formatsAjv: Ajv;

  /**
   * Highest-registered version handle per queue name, used to retrieve the
   * current schema in O(1).
   */
  private readonly handles: Map<string, SchemaHandle> = new Map();

  /**
   * P4.2: per-queue enforce flag. Tracked separately from the registry
   * because the registry only stores the schema itself. A queue with a
   * schema but no enforce flag is in advisory mode — the schema is
   * available for inspection / DLQ enrichment but `validate()` results
   * are not gated by `QueueInstance`.
   */
  private readonly enforcing: Set<string> = new Set();

  /**
   * Per-event schema cache for `validateEvent`.  Keys are
   * `event:<eventName>@<version>`.
   */
  private readonly eventSchemas: Map<string, Schema> = new Map();

  constructor() {
    this.dcValidator = new JsonSchemaValidator();
    this.registry = new InMemorySchemaRegistry({ validator: this.dcValidator });
    this.formatsAjv = buildFormatsAjv();
  }

  /**
   * Set schema for a queue.
   *
   * Registers the schema into DC's InMemorySchemaRegistry under
   * `queue:<queueName>`.  The format-aware Ajv is used to verify the schema
   * is compilable, matching the previous throw-on-invalid-schema behaviour.
   *
   * P4.2: pass `opts.enforce = true` to register the schema as
   * authoritative (sends that fail validation are rejected). Default
   * is advisory — schema stored as metadata only.
   */
  setSchema(queueName: string, schema: object, opts?: { enforce?: boolean }): void {
    // Validate the schema is compilable using the format-aware Ajv.  This
    // surfaces errors like `type: 'invalid-type'` at registration time — the
    // same behaviour callers relied on with the old Ajv.compile() path.
    try {
      this.formatsAjv.compile(schema);
    } catch (err) {
      logger.error({ queueName, err }, 'Failed to compile schema');
      throw new Error(`Invalid JSON Schema: ${(err as Error).message}`);
    }

    const registryName = `queue:${queueName}`;

    // Re-register: bump to a new version if the queue already has a schema.
    const existing = this.handles.get(queueName);
    let handle: SchemaHandle;
    if (existing) {
      // `evolve` checks backward compat by default; we use 'none' so
      // operators can freely replace schemas on queues.
      handle = this.registry.evolve(registryName, schema as Schema, { compatMode: 'none' });
    } else {
      handle = this.registry.register(registryName, schema as Schema);
    }
    this.handles.set(queueName, handle);

    // P4.2: enforce flag is opt-in. Default false = advisory mode.
    if (opts?.enforce) {
      this.enforcing.add(queueName);
    } else {
      this.enforcing.delete(queueName);
    }

    logger.info(
      { queueName, enforce: opts?.enforce === true },
      'Message schema configured',
    );
  }

  /**
   * P4.2 — true iff the queue has both a registered schema AND
   * opt-in enforcement enabled. `QueueInstance` consults this on the
   * send hot path; advisory schemas (no enforce) skip validation
   * entirely.
   */
  isEnforcing(queueName: string): boolean {
    return this.handles.has(queueName) && this.enforcing.has(queueName);
  }

  /**
   * Remove schema for a queue.
   */
  clearSchema(queueName: string): void {
    this.handles.delete(queueName);
    this.enforcing.delete(queueName);
    logger.info({ queueName }, 'Message schema cleared');
  }

  /**
   * Get schema for a queue, or null if not configured.
   */
  getSchema(queueName: string): object | null {
    const handle = this.handles.get(queueName);
    if (!handle) return null;
    const entry = this.registry.get(handle);
    return entry ? (entry.schema as object) : null;
  }

  /**
   * Validate message body against queue schema.
   * Returns validation result with errors if invalid.
   */
  validate(queueName: string, messageBody: string): { valid: boolean; errors?: string[] } {
    const handle = this.handles.get(queueName);
    if (!handle) {
      // No schema configured — allow all.
      return { valid: true };
    }

    const entry = this.registry.get(handle);
    if (!entry) {
      return { valid: true };
    }

    let parsedBody: unknown;
    try {
      parsedBody = JSON.parse(messageBody);
    } catch {
      return {
        valid: false,
        errors: ['Message body must be valid JSON when schema validation is enabled'],
      };
    }

    // Use the format-aware Ajv for the actual payload validation so that
    // format keywords (email, date-time, …) are enforced.
    const compiled = this.formatsAjv.compile(entry.schema as object);
    const valid = compiled(parsedBody);

    if (valid) {
      return { valid: true };
    }

    const errors = (compiled.errors ?? []).map((e) => {
      const path = e.instancePath || '/';
      return `${path}: ${e.message}`;
    });

    logger.warn({ queueName, errors }, 'Schema validation failed');
    return { valid: false, errors: errors.length ? errors : ['Validation failed'] };
  }

  /**
   * Check if schema is configured for a queue.
   */
  hasSchema(queueName: string): boolean {
    return this.handles.has(queueName);
  }

  /**
   * Phase 5 (wave3-mq-7) — event-name + version keyed validation, used
   * by the publish path against schemas fetched from event-catalog.
   *
   * Caches the schema on first use; subsequent calls for the same
   * (eventName, version) pair hit the cache.  Separate from the
   * queue-keyed `setSchema/validate` API so the two coexist.
   *
   * Accepts either a JSON-encoded string (publish-side: raw message
   * body) or an already-deserialized value (receive-side: the
   * `payload` field already lifted out of the EventEnvelope).
   * Strings are JSON.parse'd; any other value is validated as-is.
   */
  validateEvent(
    eventName: string,
    version: number,
    schema: object,
    bodyOrPayload: unknown,
  ): { valid: boolean; errors?: Array<{ path: string; message: string }> } {
    const key = `event:${eventName}@${version}`;

    if (!this.eventSchemas.has(key)) {
      this.eventSchemas.set(key, schema as Schema);
    }

    let parsed: unknown;
    if (typeof bodyOrPayload === 'string') {
      try {
        parsed = JSON.parse(bodyOrPayload);
      } catch {
        return {
          valid: false,
          errors: [{ path: '/', message: 'message_body must be valid JSON when schema validation is enabled' }],
        };
      }
    } else {
      parsed = bodyOrPayload;
    }

    const cachedSchema = this.eventSchemas.get(key)!;

    // Use the format-aware Ajv for event validation too.
    let compileFn: ReturnType<Ajv['compile']>;
    try {
      compileFn = this.formatsAjv.compile(cachedSchema);
    } catch (err) {
      logger.error({ eventName, version, err }, 'Failed to compile event schema');
      return {
        valid: false,
        errors: [{ path: '/', message: `invalid schema: ${(err as Error).message}` }],
      };
    }

    const valid = compileFn(parsed);
    if (valid) return { valid: true };

    const errors = (compileFn.errors ?? []).map((e) => ({
      path: e.instancePath || '/',
      message: e.message ?? 'validation failed',
    }));

    return {
      valid: false,
      errors: errors.length ? errors : [{ path: '/', message: 'validation failed' }],
    };
  }
}

// Phase 5 (wave3-mq-7) — fetches event schemas from event-catalog
// (`GET /api/events/{name}?version=N`) with a 60s in-memory TTL cache
// per the MQ_SCHEMA_VALIDATION design doc.
//
// Contract built against (per design doc):
//   200 { name, version, schema, validationMode: 'off'|'warn'|'strict' }
//   404 — event undeclared
//
// On any fetch failure (network, non-200, malformed JSON) the client
// returns `null` and callers should treat that as "validationMode: off"
// — i.e. accept the publish and log a warning. We never block the
// publish path on a catalog outage.
//
// LOC-minded: no extra deps; uses global fetch (Node 20+).

import logger from '../logger.js';
import { type MetricsPort, getDefaultMetricsPort } from './MetricsPort.js';

export type ValidationMode = 'off' | 'warn' | 'strict';

export interface CatalogSchemaResponse {
  name: string;
  version: number;
  schema: object;
  validationMode: ValidationMode;
}

interface CacheEntry {
  /** null marker for "fetched but not found / network error" — also TTL'd so we retry. */
  value: CatalogSchemaResponse | null;
  /** Epoch ms when this entry expires (Date.now() >= expiresAt → stale). */
  expiresAt: number;
  /** Refresh in-flight; concurrent callers wait on the same promise. */
  refreshing?: Promise<CatalogSchemaResponse | null>;
}

export interface SchemaCatalogClientOptions {
  /** Base URL of event-catalog. Default `http://localhost:3010`. */
  baseUrl?: string;
  /** Cache TTL in ms. Default 60_000 (60s) per design doc. */
  ttlMs?: number;
  /** Per-request timeout in ms. Default 2_000. */
  timeoutMs?: number;
  /** Override `fetch` for tests. Defaults to global `fetch`. */
  fetchImpl?: typeof fetch;
  /**
   * Bearer token for event-catalog, which challenges reads whenever its
   * own token is set. Defaults to `EVENT_CATALOG_AUTH_TOKEN`.
   */
  authToken?: string;
  /** Metrics port for `schema_lookup_failed_total`. Defaults to the process-wide port. */
  metrics?: MetricsPort;
}

export class SchemaCatalogClient {
  private readonly baseUrl: string;
  private readonly ttlMs: number;
  private readonly timeoutMs: number;
  private readonly fetchImpl: typeof fetch;
  private readonly headers: Record<string, string>;
  private readonly explicitMetrics?: MetricsPort;
  private readonly cache: Map<string, CacheEntry> = new Map();

  constructor(opts: SchemaCatalogClientOptions = {}) {
    this.explicitMetrics = opts.metrics;
    this.baseUrl = (opts.baseUrl ?? 'http://localhost:3010').replace(/\/+$/, '');
    this.ttlMs = opts.ttlMs ?? 60_000;
    this.timeoutMs = opts.timeoutMs ?? 2_000;
    this.fetchImpl = opts.fetchImpl ?? (globalThis.fetch as typeof fetch);
    const token = (opts.authToken ?? process.env.EVENT_CATALOG_AUTH_TOKEN)?.trim();
    this.headers = token ? { Authorization: `Bearer ${token}` } : {};
  }

  /**
   * Fetch a schema descriptor for an event, using cache when fresh.
   *
   * Returns `null` on miss (404), network failure, or malformed
   * response — callers should treat null as "off" mode (accept publish).
   */
  async getSchema(eventName: string, version?: number): Promise<CatalogSchemaResponse | null> {
    const key = this.cacheKey(eventName, version);
    const now = Date.now();
    const entry = this.cache.get(key);

    if (entry && now < entry.expiresAt) {
      return entry.value;
    }

    // Stale or missing — fetch. If another caller already started a
    // fetch for the same key, await its promise (single-flight).
    if (entry?.refreshing) {
      return entry.refreshing;
    }

    const promise = this.fetchAndCache(eventName, version, key);
    // Stash the in-flight promise so concurrent callers single-flight.
    if (entry) {
      entry.refreshing = promise;
    } else {
      this.cache.set(key, { value: null, expiresAt: 0, refreshing: promise });
    }
    return promise;
  }

  /** Clear all cached entries — used by tests and admin tooling. */
  clearCache(): void {
    this.cache.clear();
  }

  private cacheKey(eventName: string, version?: number): string {
    return version === undefined ? eventName : `${eventName}@${version}`;
  }

  private async fetchAndCache(
    eventName: string,
    version: number | undefined,
    key: string,
  ): Promise<CatalogSchemaResponse | null> {
    let value: CatalogSchemaResponse | null = null;
    try {
      value = await this.fetchOnce(eventName, version);
    } catch (err) {
      (this.explicitMetrics ?? getDefaultMetricsPort()).incrementCounter('schema_lookup_failed_total', 1);
      logger.warn(
        { eventName, version, err: (err as Error).message },
        'SchemaCatalogClient: fetch failed; treating as off',
      );
      value = null;
    }
    this.cache.set(key, {
      value,
      expiresAt: Date.now() + this.ttlMs,
    });
    return value;
  }

  private async fetchOnce(
    eventName: string,
    version: number | undefined,
  ): Promise<CatalogSchemaResponse | null> {
    const qs = version === undefined ? '' : `?version=${encodeURIComponent(String(version))}`;
    const url = `${this.baseUrl}/api/events/${encodeURIComponent(eventName)}${qs}`;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const res = await this.fetchImpl(url, { signal: controller.signal, headers: this.headers });
      if (res.status === 404) {
        // Event undeclared — treat as "off".
        return null;
      }
      if (!res.ok) {
        throw new Error(`event-catalog responded ${res.status}`);
      }
      const body = (await res.json()) as Partial<CatalogSchemaResponse>;
      if (!body || typeof body.name !== 'string' || !body.schema || typeof body.schema !== 'object') {
        throw new Error('malformed event-catalog response');
      }
      const mode: ValidationMode = body.validationMode === 'warn' || body.validationMode === 'strict'
        ? body.validationMode
        : 'off';
      return {
        name: body.name,
        version: typeof body.version === 'number' ? body.version : 0,
        schema: body.schema,
        validationMode: mode,
      };
    } finally {
      clearTimeout(timer);
    }
  }
}

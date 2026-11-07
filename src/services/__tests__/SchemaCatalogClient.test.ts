// Unit tests for SchemaCatalogClient — Phase 5 (wave3-mq-7).

import {
  SchemaCatalogClient,
  type CatalogSchemaResponse,
} from '../SchemaCatalogClient.js';

type FetchImpl = typeof fetch;

function makeFetch(handler: (url: string) => Promise<Response> | Response): FetchImpl {
  return (async (input: RequestInfo | URL) => {
    const url = typeof input === 'string' ? input : input.toString();
    return handler(url);
  }) as FetchImpl;
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

describe('SchemaCatalogClient', () => {
  it('caches responses for the configured TTL (cache hit)', async () => {
    let calls = 0;
    const fetchImpl = makeFetch(() => {
      calls += 1;
      return jsonResponse({
        name: 'activity.recorded',
        version: 1,
        schema: { type: 'object' },
        validationMode: 'warn',
      } satisfies CatalogSchemaResponse);
    });
    const client = new SchemaCatalogClient({ ttlMs: 60_000, fetchImpl });
    const a = await client.getSchema('activity.recorded');
    const b = await client.getSchema('activity.recorded');
    expect(a).not.toBeNull();
    expect(b).toEqual(a);
    expect(calls).toBe(1);
  });

  it('refetches after TTL expires (cache miss)', async () => {
    let calls = 0;
    const fetchImpl = makeFetch(() => {
      calls += 1;
      return jsonResponse({
        name: 'x',
        version: 1,
        schema: { type: 'object' },
        validationMode: 'off',
      });
    });
    const client = new SchemaCatalogClient({ ttlMs: 5, fetchImpl });
    await client.getSchema('x');
    await new Promise((r) => setTimeout(r, 15));
    await client.getSchema('x');
    expect(calls).toBe(2);
  });

  it('returns null on 404 and caches the negative result', async () => {
    let calls = 0;
    const fetchImpl = makeFetch(() => {
      calls += 1;
      return new Response('not found', { status: 404 });
    });
    const client = new SchemaCatalogClient({ ttlMs: 60_000, fetchImpl });
    expect(await client.getSchema('unknown.event')).toBeNull();
    expect(await client.getSchema('unknown.event')).toBeNull();
    expect(calls).toBe(1);
  });

  it('returns null when fetch rejects (network failure)', async () => {
    const fetchImpl = makeFetch(() => {
      throw new Error('ECONNREFUSED');
    });
    const client = new SchemaCatalogClient({ fetchImpl });
    expect(await client.getSchema('any.event')).toBeNull();
  });

  it('returns null on non-200/404 response', async () => {
    const fetchImpl = makeFetch(() => new Response('boom', { status: 500 }));
    const client = new SchemaCatalogClient({ fetchImpl });
    expect(await client.getSchema('any.event')).toBeNull();
  });

  it('returns null on malformed body', async () => {
    const fetchImpl = makeFetch(() => jsonResponse({ name: 'x' /* missing schema */ }));
    const client = new SchemaCatalogClient({ fetchImpl });
    expect(await client.getSchema('any.event')).toBeNull();
  });

  it('passes version as query string when supplied', async () => {
    let observedUrl = '';
    const fetchImpl = makeFetch((url) => {
      observedUrl = url;
      return jsonResponse({
        name: 'x',
        version: 3,
        schema: { type: 'object' },
        validationMode: 'strict',
      });
    });
    const client = new SchemaCatalogClient({ fetchImpl });
    await client.getSchema('x', 3);
    expect(observedUrl).toContain('?version=3');
  });

  it('coerces unknown validationMode to off', async () => {
    const fetchImpl = makeFetch(() =>
      jsonResponse({
        name: 'x',
        version: 1,
        schema: { type: 'object' },
        validationMode: 'bogus',
      }),
    );
    const client = new SchemaCatalogClient({ fetchImpl });
    const res = await client.getSchema('x');
    expect(res?.validationMode).toBe('off');
  });

  it('single-flights concurrent fetches for the same key (line 79)', async () => {
    // Two concurrent getSchema() calls during one in-flight fetch must
    // share the same network call — protects event-catalog from N-fold
    // fan-out on cold-cache bursts.
    let calls = 0;
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const fetchImpl = makeFetch(async () => {
      calls += 1;
      await gate;
      return jsonResponse({
        name: 'burst.event',
        version: 1,
        schema: { type: 'object' },
        validationMode: 'warn',
      } satisfies CatalogSchemaResponse);
    });
    const client = new SchemaCatalogClient({ ttlMs: 60_000, fetchImpl });

    const p1 = client.getSchema('burst.event');
    const p2 = client.getSchema('burst.event');
    // Yield so both calls reach the single-flight branch before fetch resolves.
    await Promise.resolve();
    release!();
    const [a, b] = await Promise.all([p1, p2]);

    expect(calls).toBe(1);
    expect(a).not.toBeNull();
    expect(b).toBe(a);
  });

  it('aborts and returns null when the request exceeds timeoutMs', async () => {
    // Pin the abort-timer branch in fetchOnce: a fetch that never
    // resolves should be aborted by the AbortController after timeoutMs
    // and surface as null (fail-open) rather than hanging the caller.
    const fetchImpl: FetchImpl = ((_url: RequestInfo | URL, init?: RequestInit) =>
      new Promise<Response>((_resolve, reject) => {
        init?.signal?.addEventListener('abort', () => {
          reject(new Error('aborted'));
        });
      })) as FetchImpl;
    const client = new SchemaCatalogClient({ fetchImpl, timeoutMs: 5 });
    const res = await client.getSchema('slow.event');
    expect(res).toBeNull();
  });

  it('clearCache() forces the next getSchema to refetch (line 94)', async () => {
    let calls = 0;
    const fetchImpl = makeFetch(() => {
      calls += 1;
      return jsonResponse({
        name: 'x',
        version: 1,
        schema: { type: 'object' },
        validationMode: 'off',
      });
    });
    const client = new SchemaCatalogClient({ ttlMs: 60_000, fetchImpl });
    await client.getSchema('x');
    expect(calls).toBe(1);
    // Without clearCache(), a second call inside the TTL would not hit fetch.
    client.clearCache();
    await client.getSchema('x');
    expect(calls).toBe(2);
  });

  describe('bearer token (event-catalog gates reads)', () => {
    const descriptor = { name: 'e', version: 1, schema: { type: 'object' }, validationMode: 'strict' };
    const capture = () => {
      const seen: Array<string | null> = [];
      const fetchImpl = (async (_input: RequestInfo | URL, init?: RequestInit) => {
        seen.push(new Headers(init?.headers).get('authorization'));
        return jsonResponse(descriptor);
      }) as typeof fetch;
      return { seen, fetchImpl };
    };

    it('sends Authorization: Bearer from the authToken option', async () => {
      const { seen, fetchImpl } = capture();
      await new SchemaCatalogClient({ fetchImpl, authToken: 'catalog-token-123' }).getSchema('e');
      expect(seen).toEqual(['Bearer catalog-token-123']);
    });

    it('falls back to EVENT_CATALOG_AUTH_TOKEN', async () => {
      const prev = process.env.EVENT_CATALOG_AUTH_TOKEN;
      process.env.EVENT_CATALOG_AUTH_TOKEN = 'env-token-456';
      try {
        const { seen, fetchImpl } = capture();
        await new SchemaCatalogClient({ fetchImpl }).getSchema('e');
        expect(seen).toEqual(['Bearer env-token-456']);
      } finally {
        if (prev === undefined) delete process.env.EVENT_CATALOG_AUTH_TOKEN;
        else process.env.EVENT_CATALOG_AUTH_TOKEN = prev;
      }
    });

    it('sends no Authorization header when no token is configured', async () => {
      const prev = process.env.EVENT_CATALOG_AUTH_TOKEN;
      delete process.env.EVENT_CATALOG_AUTH_TOKEN;
      try {
        const { seen, fetchImpl } = capture();
        await new SchemaCatalogClient({ fetchImpl }).getSchema('e');
        expect(seen).toEqual([null]);
      } finally {
        if (prev !== undefined) process.env.EVENT_CATALOG_AUTH_TOKEN = prev;
      }
    });
  });

  it('counts schema_lookup_failed_total on the fail-open path, not on 404 or success', async () => {
    const counts: Record<string, number> = {};
    const metrics = { incrementCounter: (n: string, v: number) => { counts[n] = (counts[n] ?? 0) + v; } } as any;
    const bad = new SchemaCatalogClient({ metrics, fetchImpl: makeFetch(() => jsonResponse({}, 401)) });
    expect(await bad.getSchema('a.b')).toBeNull();
    expect(counts.schema_lookup_failed_total).toBe(1);
    const missing = new SchemaCatalogClient({ metrics, fetchImpl: makeFetch(() => jsonResponse({}, 404)) });
    expect(await missing.getSchema('a.c')).toBeNull();
    const down = new SchemaCatalogClient({ metrics, fetchImpl: (async () => { throw new Error('ECONNREFUSED'); }) as FetchImpl });
    await down.getSchema('a.d');
    expect(counts.schema_lookup_failed_total).toBe(2);
  });
});

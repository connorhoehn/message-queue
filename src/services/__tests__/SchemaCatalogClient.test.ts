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
});

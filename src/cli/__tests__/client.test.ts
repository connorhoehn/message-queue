// Direct unit coverage for src/cli/client.ts.
//
// Every `mq` CLI subcommand depends on the six HTTP wrappers below. We pin
// the wire contract here so a future refactor (switching fetch backends,
// adding retry/auth headers, changing the error-message shape) cannot
// silently break the operator-facing CLI surface.
//
// Refs hub#1329.

import { jest } from '@jest/globals';

type ClientModule = typeof import('../client.js');

const TEST_BASE = 'http://mq-test.local:1234';

let client: ClientModule;
let originalFetch: typeof globalThis.fetch | undefined;

beforeAll(async () => {
  process.env.MQ_URL = TEST_BASE;
  originalFetch = globalThis.fetch;
  client = await import('../client.js');
});

afterAll(() => {
  if (originalFetch === undefined) {
    delete (globalThis as { fetch?: typeof globalThis.fetch }).fetch;
  } else {
    globalThis.fetch = originalFetch;
  }
});

function mockFetchOk(payload: unknown): jest.Mock {
  const fn = jest.fn(async () => ({
    ok: true,
    status: 200,
    json: async () => payload,
    text: async () => (typeof payload === 'string' ? payload : JSON.stringify(payload)),
  })) as unknown as jest.Mock;
  globalThis.fetch = fn as unknown as typeof globalThis.fetch;
  return fn;
}

function mockFetchErr(status: number, errBody: unknown): jest.Mock {
  const fn = jest.fn(async () => ({
    ok: false,
    status,
    json: async () => errBody,
    text: async () => (typeof errBody === 'string' ? errBody : JSON.stringify(errBody)),
  })) as unknown as jest.Mock;
  globalThis.fetch = fn as unknown as typeof globalThis.fetch;
  return fn;
}

describe('src/cli/client.ts', () => {
  describe('httpGet', () => {
    it('GETs baseUrl+path and returns parsed JSON on 2xx', async () => {
      const fetchMock = mockFetchOk({ queues: ['q1', 'q2'] });
      const result = await client.httpGet('/api/v1/queues');
      expect(result).toEqual({ queues: ['q1', 'q2'] });
      expect(fetchMock).toHaveBeenCalledTimes(1);
      const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit | undefined];
      expect(url).toBe(`${TEST_BASE}/api/v1/queues`);
      // No init object passed for plain GET (default verb).
      expect(init).toBeUndefined();
    });

    it('throws Error with status + stringified body on non-2xx', async () => {
      mockFetchErr(404, { error: 'not found' });
      await expect(client.httpGet('/api/v1/queues/missing')).rejects.toThrow(
        'HTTP 404: {"error":"not found"}',
      );
    });
  });

  describe('httpGetText', () => {
    it('GETs baseUrl+path and returns body text on 2xx', async () => {
      const fetchMock = mockFetchOk('# HELP mq_messages_in_flight\n');
      const result = await client.httpGetText('/metrics');
      expect(result).toBe('# HELP mq_messages_in_flight\n');
      const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit | undefined];
      expect(url).toBe(`${TEST_BASE}/metrics`);
      expect(init).toBeUndefined();
    });

    it('throws Error("HTTP <status>") without parsing body on non-2xx', async () => {
      // Distinct from httpGet's error path: no JSON.stringify of body.
      mockFetchErr(503, { whatever: 'ignored' });
      await expect(client.httpGetText('/metrics')).rejects.toThrow('HTTP 503');
      await expect(client.httpGetText('/metrics')).rejects.not.toThrow(/ignored/);
    });
  });

  describe('httpPost', () => {
    it('POSTs JSON body with Content-Type and returns parsed JSON', async () => {
      const fetchMock = mockFetchOk({ messageId: 'm-1' });
      const body = { message_body: 'hello', delay_seconds: 5 };
      const result = await client.httpPost('/api/v1/queues/q1/messages', body);
      expect(result).toEqual({ messageId: 'm-1' });
      const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
      expect(url).toBe(`${TEST_BASE}/api/v1/queues/q1/messages`);
      expect(init.method).toBe('POST');
      expect(init.headers).toEqual({ 'Content-Type': 'application/json' });
      expect(init.body).toBe(JSON.stringify(body));
    });

    it('throws Error with status + stringified body on non-2xx', async () => {
      mockFetchErr(400, { error: 'invalid body' });
      await expect(
        client.httpPost('/api/v1/queues/q1/messages', { x: 1 }),
      ).rejects.toThrow('HTTP 400: {"error":"invalid body"}');
    });
  });

  describe('httpPut', () => {
    it('PUTs JSON body with Content-Type and returns parsed JSON', async () => {
      const fetchMock = mockFetchOk({ updated: true });
      const body = { retention_period: 86400 };
      const result = await client.httpPut('/api/v1/queues/q1', body);
      expect(result).toEqual({ updated: true });
      const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
      expect(url).toBe(`${TEST_BASE}/api/v1/queues/q1`);
      expect(init.method).toBe('PUT');
      expect(init.headers).toEqual({ 'Content-Type': 'application/json' });
      expect(init.body).toBe(JSON.stringify(body));
    });

    it('throws Error with status + stringified body on non-2xx', async () => {
      mockFetchErr(409, { error: 'queue exists with different config' });
      await expect(client.httpPut('/api/v1/queues/q1', {})).rejects.toThrow(
        'HTTP 409: {"error":"queue exists with different config"}',
      );
    });
  });

  describe('httpPatch', () => {
    it('PATCHes JSON body with Content-Type and returns parsed JSON', async () => {
      const fetchMock = mockFetchOk({ patched: 3 });
      const body = { visibility_timeout: 60 };
      const result = await client.httpPatch('/api/v1/queues/q1', body);
      expect(result).toEqual({ patched: 3 });
      const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
      expect(url).toBe(`${TEST_BASE}/api/v1/queues/q1`);
      expect(init.method).toBe('PATCH');
      expect(init.headers).toEqual({ 'Content-Type': 'application/json' });
      expect(init.body).toBe(JSON.stringify(body));
    });

    it('throws Error with status + stringified body on non-2xx', async () => {
      mockFetchErr(422, { error: 'visibility_timeout out of range' });
      await expect(client.httpPatch('/api/v1/queues/q1', {})).rejects.toThrow(
        'HTTP 422: {"error":"visibility_timeout out of range"}',
      );
    });
  });

  describe('httpDelete', () => {
    it('DELETEs baseUrl+path and returns parsed JSON on 2xx', async () => {
      const fetchMock = mockFetchOk({ deleted: true });
      const result = await client.httpDelete('/api/v1/queues/q1');
      expect(result).toEqual({ deleted: true });
      const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
      expect(url).toBe(`${TEST_BASE}/api/v1/queues/q1`);
      expect(init.method).toBe('DELETE');
      // No Content-Type / body for plain DELETE — pin the wire shape.
      expect(init.headers).toBeUndefined();
      expect(init.body).toBeUndefined();
    });

    it('throws Error with status + stringified body on non-2xx', async () => {
      mockFetchErr(404, { error: 'queue not found' });
      await expect(client.httpDelete('/api/v1/queues/missing')).rejects.toThrow(
        'HTTP 404: {"error":"queue not found"}',
      );
    });
  });

  describe('baseUrl fallback when MQ_URL is unset', () => {
    // Pins the `process.env.MQ_URL || `http://${config.host}:${config.port}``
    // fallback branch (right-hand side of the OR). With MQ_URL absent, the
    // wrappers must compose a URL from the loaded AppConfig instead of
    // throwing or sending a bare path.
    it('composes baseUrl from loadConfig() when MQ_URL is absent', async () => {
      const prevMqUrl = process.env.MQ_URL;
      const prevHost = process.env.HOST;
      const prevPort = process.env.PORT;
      delete process.env.MQ_URL;
      process.env.HOST = '127.0.0.99';
      process.env.PORT = '4321';

      jest.resetModules();
      try {
        const fresh = (await import('../client.js')) as ClientModule;
        const fetchMock = mockFetchOk({ ok: true });
        await fresh.httpGet('/health');
        const [url] = fetchMock.mock.calls[0] as [string, RequestInit | undefined];
        expect(url).toBe('http://127.0.0.99:4321/health');
      } finally {
        if (prevMqUrl === undefined) delete process.env.MQ_URL;
        else process.env.MQ_URL = prevMqUrl;
        if (prevHost === undefined) delete process.env.HOST;
        else process.env.HOST = prevHost;
        if (prevPort === undefined) delete process.env.PORT;
        else process.env.PORT = prevPort;
      }
    });
  });
});

// Unit tests for quota middleware

import { QuotaEnforcer } from '../quotaMiddleware.js';
import { Request, Response, NextFunction } from 'express';

// Set NODE_ENV to production to avoid pino-pretty dependency
process.env.NODE_ENV = 'production';

describe('QuotaEnforcer', () => {
  let quotaEnforcer: QuotaEnforcer;

  beforeEach(() => {
    quotaEnforcer = new QuotaEnforcer({
      enabled: true,
    });
  });

  describe('setClientQuota / clearClientQuota', () => {
    it('should set and retrieve client quota', async () => {
      await quotaEnforcer.setClientQuota('client-1', {
        produceMsgsPerSec: 10,
        consumeMsgsPerSec: 5,
      });

      const quotas = await quotaEnforcer.listQuotas();
      expect(quotas).toHaveLength(1);
      expect(quotas[0].identity).toBe('client-1');
      expect(quotas[0].limits.produceMsgsPerSec).toBe(10);
      expect(quotas[0].limits.consumeMsgsPerSec).toBe(5);
    });

    it('should clear client quota', async () => {
      await quotaEnforcer.setClientQuota('client-1', { produceMsgsPerSec: 10 });
      await quotaEnforcer.clearClientQuota('client-1');

      const quotas = await quotaEnforcer.listQuotas();
      expect(quotas).toHaveLength(0);
    });
  });

  describe('sendQuotaCheck middleware', () => {
    it('should allow requests when quota disabled', async () => {
      const disabledEnforcer = new QuotaEnforcer({ enabled: false });
      const middleware = disabledEnforcer.sendQuotaCheck();

      const req = {
        header: () => 'client-1',
        body: { message_body: 'test' },
      } as unknown as Request;

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      await middleware(req, res, next);

      expect(nextCalled).toBe(true);
    });

    it('should allow requests under quota', async () => {
      await quotaEnforcer.setClientQuota('client-1', {
        produceMsgsPerSec: 10,
        produceBurst: 10,
      });

      const middleware = quotaEnforcer.sendQuotaCheck();

      const req = {
        header: (name: string) => (name === 'X-Client-ID' ? 'client-1' : undefined),
        body: { message_body: 'test' },
      } as unknown as Request;

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      await middleware(req, res, next);

      expect(nextCalled).toBe(true);
    });

    it('should deny requests over quota with 429 and Retry-After header', async () => {
      await quotaEnforcer.setClientQuota('client-1', {
        produceMsgsPerSec: 1,
        produceBurst: 1,
      });

      const middleware = quotaEnforcer.sendQuotaCheck();

      const req = {
        header: (name: string) => (name === 'X-Client-ID' ? 'client-1' : undefined),
        body: { message_body: 'test' },
      } as unknown as Request;

      let nextCount = 0;
      const next = (() => {
        nextCount++;
      }) as unknown as NextFunction;

      // First request - consume the single token
      const res1 = {} as Response;
      await middleware(req, res1, next);
      expect(nextCount).toBe(1);

      // Second request - should be denied
      let statusCode = 0;
      let retryAfterHeader = '';
      let jsonResponse: any = null;

      const res2 = {
        status: (code: number) => {
          statusCode = code;
          return res2;
        },
        header: (name: string, value: string) => {
          if (name === 'Retry-After') retryAfterHeader = value;
          return res2;
        },
        json: (data: any) => {
          jsonResponse = data;
          return res2;
        },
      } as unknown as Response;

      await middleware(req, res2, next);

      expect(statusCode).toBe(429);
      expect(retryAfterHeader).toBeTruthy();
      expect(jsonResponse.error).toBe('Too Many Requests');
      expect(nextCount).toBe(1); // Not called again
    });

    it('should count batch messages correctly', async () => {
      await quotaEnforcer.setClientQuota('client-1', {
        produceMsgsPerSec: 5,
        produceBurst: 5,
      });

      const middleware = quotaEnforcer.sendQuotaCheck();

      const req = {
        header: (name: string) => (name === 'X-Client-ID' ? 'client-1' : undefined),
        body: {
          entries: [
            { message_body: 'msg1' },
            { message_body: 'msg2' },
            { message_body: 'msg3' },
          ],
        },
      } as unknown as Request;

      let nextCount = 0;
      const next = (() => {
        nextCount++;
      }) as unknown as NextFunction;

      // First batch - consumes 3 tokens
      const res1 = {} as Response;
      await middleware(req, res1, next);
      expect(nextCount).toBe(1);

      // Second batch - another 3 should exceed the limit of 5
      let statusCode = 0;
      const res2 = {
        status: (code: number) => {
          statusCode = code;
          return res2;
        },
        header: () => res2,
        json: () => res2,
      } as unknown as Response;

      await middleware(req, res2, next);

      expect(statusCode).toBe(429);
      expect(nextCount).toBe(1); // Not incremented
    });
  });

  describe('receiveQuotaCheck middleware', () => {
    it('should allow requests under quota', async () => {
      await quotaEnforcer.setClientQuota('client-1', {
        consumeMsgsPerSec: 10,
        consumeBurst: 10,
      });

      const middleware = quotaEnforcer.receiveQuotaCheck();

      const req = {
        header: (name: string) => (name === 'X-Client-ID' ? 'client-1' : undefined),
        query: { max_messages: '5' },
      } as unknown as Request;

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      await middleware(req, res, next);

      expect(nextCalled).toBe(true);
    });

    it('should deny requests over quota with 429', async () => {
      await quotaEnforcer.setClientQuota('client-1', {
        consumeMsgsPerSec: 1,
        consumeBurst: 1,
      });

      const middleware = quotaEnforcer.receiveQuotaCheck();

      const req = {
        header: (name: string) => (name === 'X-Client-ID' ? 'client-1' : undefined),
        query: { max_messages: '1' },
      } as unknown as Request;

      let nextCount = 0;
      const next = (() => {
        nextCount++;
      }) as unknown as NextFunction;

      // First request - consume the single token
      const res1 = {} as Response;
      await middleware(req, res1, next);
      expect(nextCount).toBe(1);

      // Second request - should be denied
      let statusCode = 0;
      const res2 = {
        status: (code: number) => {
          statusCode = code;
          return res2;
        },
        header: () => res2,
        json: () => res2,
      } as unknown as Response;

      await middleware(req, res2, next);

      expect(statusCode).toBe(429);
      expect(nextCount).toBe(1);
    });

    it('should use max_messages from query for token count', async () => {
      await quotaEnforcer.setClientQuota('client-1', {
        consumeMsgsPerSec: 10,
        consumeBurst: 10,
      });

      const middleware = quotaEnforcer.receiveQuotaCheck();

      const req = {
        header: (name: string) => (name === 'X-Client-ID' ? 'client-1' : undefined),
        query: { max_messages: '8' },
      } as unknown as Request;

      let nextCount = 0;
      const next = (() => {
        nextCount++;
      }) as unknown as NextFunction;

      // First request - consumes 8 tokens
      const res1 = {} as Response;
      await middleware(req, res1, next);
      expect(nextCount).toBe(1);

      // Second request - another 8 should exceed
      let statusCode = 0;
      const res2 = {
        status: (code: number) => {
          statusCode = code;
          return res2;
        },
        header: () => res2,
        json: () => res2,
      } as unknown as Response;

      await middleware(req, res2, next);

      expect(statusCode).toBe(429);
      expect(nextCount).toBe(1);
    });
  });

  describe('client identification', () => {
    it('should use X-Client-ID header when present', async () => {
      await quotaEnforcer.setClientQuota('client-abc', {
        produceMsgsPerSec: 1,
        produceBurst: 1,
      });

      const middleware = quotaEnforcer.sendQuotaCheck();

      const req = {
        header: (name: string) => (name === 'X-Client-ID' ? 'client-abc' : undefined),
        body: { message_body: 'test' },
      } as unknown as Request;

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      await middleware(req, res, next);
      expect(nextCalled).toBe(true);
    });

    it('should fallback to X-Forwarded-For when X-Client-ID absent', async () => {
      await quotaEnforcer.setClientQuota('192.168.1.1', {
        produceMsgsPerSec: 1,
        produceBurst: 1,
      });

      const middleware = quotaEnforcer.sendQuotaCheck();

      const req = {
        header: (name: string) =>
          name === 'X-Forwarded-For' ? '192.168.1.1, 10.0.0.1' : undefined,
        body: { message_body: 'test' },
      } as unknown as Request;

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      await middleware(req, res, next);
      expect(nextCalled).toBe(true);
    });
  });
});

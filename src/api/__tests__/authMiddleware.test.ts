// Unit tests for auth middleware

import { AuthManager } from '../authMiddleware.js';
import logger from '../../logger.js';
import { Request, Response, NextFunction } from 'express';

// Set NODE_ENV to production to avoid pino-pretty dependency
process.env.NODE_ENV = 'production';

describe('AuthManager', () => {
  let authManager: AuthManager;

  beforeEach(() => {
    authManager = new AuthManager({ enabled: true });
  });

  describe('ACL management', () => {
    it('should set and retrieve queue ACL', () => {
      authManager.setQueueACL('test-queue', {
        allowSend: ['token-1', 'token-2'],
        allowReceive: ['token-1'],
        allowAdmin: ['token-admin'],
      });

      const acl = authManager.getQueueACL('test-queue');
      expect(acl).not.toBeNull();
      expect(acl?.allowSend).toEqual(['token-1', 'token-2']);
      expect(acl?.allowReceive).toEqual(['token-1']);
      expect(acl?.allowAdmin).toEqual(['token-admin']);
    });

    it('should return null for non-existent ACL', () => {
      const acl = authManager.getQueueACL('nonexistent');
      expect(acl).toBeNull();
    });

    it('should clear queue ACL', () => {
      authManager.setQueueACL('test-queue', {
        allowSend: ['token-1'],
        allowReceive: ['token-1'],
        allowAdmin: ['token-1'],
      });

      authManager.clearQueueACL('test-queue');
      const acl = authManager.getQueueACL('test-queue');
      expect(acl).toBeNull();
    });

    it('should list all ACLs', () => {
      authManager.setQueueACL('queue-1', {
        allowSend: ['token-1'],
        allowReceive: ['token-1'],
        allowAdmin: ['token-1'],
      });

      authManager.setQueueACL('queue-2', {
        allowSend: ['token-2'],
        allowReceive: ['token-2'],
        allowAdmin: ['token-2'],
      });

      const acls = authManager.listACLs();
      expect(acls).toHaveLength(2);
      expect(acls.map((a) => a.queueName).sort()).toEqual(['queue-1', 'queue-2']);
    });
  });

  describe('requireSendPermission middleware', () => {
    it('should allow requests when auth disabled', async () => {
      const disabledAuth = new AuthManager({ enabled: false });
      const middleware = disabledAuth.requireSendPermission();

      const req = {
        params: { queueName: 'test-queue' },
        header: () => 'some-token',
      } as unknown as Request;

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);
      expect(nextCalled).toBe(true);
    });

    it('should deny requests when no ACL configured for queue', async () => {
      const middleware = authManager.requireSendPermission();

      const req = {
        params: { queueName: 'no-acl-queue' },
        header: () => 'any-token',
      } as unknown as Request;

      let statusCode = 0;
      const res = {
        status: (code: number) => {
          statusCode = code;
          return res;
        },
        json: () => res,
      } as unknown as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);
      expect(nextCalled).toBe(false);
      expect(statusCode).toBe(403);
    });

    it('should allow requests with valid token', async () => {
      authManager.setQueueACL('secured-queue', {
        allowSend: ['valid-token'],
        allowReceive: [],
        allowAdmin: [],
      });

      const middleware = authManager.requireSendPermission();

      const req = {
        params: { queueName: 'secured-queue' },
        header: (name: string) => (name === 'X-API-Key' ? 'valid-token' : undefined),
      } as unknown as Request;

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);
      expect(nextCalled).toBe(true);
    });

    it('should deny requests with invalid token', async () => {
      authManager.setQueueACL('secured-queue', {
        allowSend: ['valid-token'],
        allowReceive: [],
        allowAdmin: [],
      });

      const middleware = authManager.requireSendPermission();

      const req = {
        params: { queueName: 'secured-queue' },
        header: (name: string) => (name === 'X-API-Key' ? 'wrong-token' : undefined),
      } as unknown as Request;

      let statusCode = 0;
      let jsonResponse: any = null;

      const res = {
        status: (code: number) => {
          statusCode = code;
          return res;
        },
        json: (data: any) => {
          jsonResponse = data;
          return res;
        },
      } as unknown as Response;

      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);

      expect(statusCode).toBe(403);
      expect(jsonResponse.error).toBe('Forbidden');
      expect(nextCalled).toBe(false);
    });

    it('should return 401 when no token is present, even if "anonymous" is listed', async () => {
      authManager.setQueueACL('public-queue', {
        allowSend: ['anonymous'],
        allowReceive: [],
        allowAdmin: [],
      });

      const middleware = authManager.requireSendPermission();

      const req = {
        params: { queueName: 'public-queue' },
        header: () => undefined,
      } as unknown as Request;

      let statusCode = 0;
      const res = {
        status: (code: number) => {
          statusCode = code;
          return res;
        },
        json: () => res,
      } as unknown as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);
      expect(nextCalled).toBe(false);
      expect(statusCode).toBe(401);
    });
  });

  describe('requireReceivePermission middleware', () => {
    it('should allow requests with valid receive token', async () => {
      authManager.setQueueACL('secured-queue', {
        allowSend: [],
        allowReceive: ['receive-token'],
        allowAdmin: [],
      });

      const middleware = authManager.requireReceivePermission();

      const req = {
        params: { queueName: 'secured-queue' },
        header: (name: string) => (name === 'X-API-Key' ? 'receive-token' : undefined),
      } as unknown as Request;

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);
      expect(nextCalled).toBe(true);
    });

    it('should deny requests with invalid receive token', async () => {
      authManager.setQueueACL('secured-queue', {
        allowSend: [],
        allowReceive: ['receive-token'],
        allowAdmin: [],
      });

      const middleware = authManager.requireReceivePermission();

      const req = {
        params: { queueName: 'secured-queue' },
        header: (name: string) => (name === 'X-API-Key' ? 'wrong-token' : undefined),
      } as unknown as Request;

      let statusCode = 0;
      const res = {
        status: (code: number) => {
          statusCode = code;
          return res;
        },
        json: () => res,
      } as unknown as Response;

      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);

      expect(statusCode).toBe(403);
      expect(nextCalled).toBe(false);
    });
  });

  describe('requireAdminPermission middleware', () => {
    it('should allow requests with valid admin token', async () => {
      authManager.setQueueACL('secured-queue', {
        allowSend: [],
        allowReceive: [],
        allowAdmin: ['admin-token'],
      });

      const middleware = authManager.requireAdminPermission();

      const req = {
        params: { queueName: 'secured-queue' },
        header: (name: string) => (name === 'X-API-Key' ? 'admin-token' : undefined),
      } as unknown as Request;

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);
      expect(nextCalled).toBe(true);
    });

    it('should deny requests with invalid admin token', async () => {
      authManager.setQueueACL('secured-queue', {
        allowSend: [],
        allowReceive: [],
        allowAdmin: ['admin-token'],
      });

      const middleware = authManager.requireAdminPermission();

      const req = {
        params: { queueName: 'secured-queue' },
        header: (name: string) => (name === 'X-API-Key' ? 'user-token' : undefined),
      } as unknown as Request;

      let statusCode = 0;
      const res = {
        status: (code: number) => {
          statusCode = code;
          return res;
        },
        json: () => res,
      } as unknown as Response;

      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);

      expect(statusCode).toBe(403);
      expect(nextCalled).toBe(false);
    });
  });

  describe('Authorization: Bearer extraction (via requireSendPermission)', () => {
    // extractToken() is private — exercise it through the public middleware
    // (same pattern as the X-API-Key tests above). The Bearer branch is the
    // canonical OAuth/JWT extraction path for service-to-service callers;
    // pin its wire contract so a future refactor (case change, prefix tweak,
    // off-by-one substring) can't silently break every Bearer integrator.

    const mkRes = (): {
      res: Response;
      statusCode: () => number;
      jsonBody: () => unknown;
    } => {
      let status = 0;
      let body: unknown = null;
      const res = {
        status: (code: number) => {
          status = code;
          return res;
        },
        json: (data: unknown) => {
          body = data;
          return res;
        },
      } as unknown as Response;
      return { res, statusCode: () => status, jsonBody: () => body };
    };

    it('allows requests with a valid Authorization: Bearer <token>', () => {
      authManager.setQueueACL('bearer-queue', {
        allowSend: ['bearer-tok'],
        allowReceive: [],
        allowAdmin: [],
      });
      const middleware = authManager.requireSendPermission();

      const req = {
        params: { queueName: 'bearer-queue' },
        header: (name: string) =>
          name === 'Authorization' ? 'Bearer bearer-tok' : undefined,
      } as unknown as Request;

      const { res, statusCode } = mkRes();
      let nextCalled = false;
      middleware(req, res, (() => {
        nextCalled = true;
      }) as unknown as NextFunction);

      expect(nextCalled).toBe(true);
      expect(statusCode()).toBe(0);
    });

    it('denies requests with a Bearer token not in the allowSend list', () => {
      authManager.setQueueACL('bearer-queue', {
        allowSend: ['bearer-tok'],
        allowReceive: [],
        allowAdmin: [],
      });
      const middleware = authManager.requireSendPermission();

      const req = {
        params: { queueName: 'bearer-queue' },
        header: (name: string) =>
          name === 'Authorization' ? 'Bearer wrong-tok' : undefined,
      } as unknown as Request;

      const { res, statusCode, jsonBody } = mkRes();
      let nextCalled = false;
      middleware(req, res, (() => {
        nextCalled = true;
      }) as unknown as NextFunction);

      expect(nextCalled).toBe(false);
      expect(statusCode()).toBe(403);
      expect((jsonBody() as { error: string }).error).toBe('Forbidden');
    });

    it('returns 401 when Authorization is present but not Bearer-prefixed', () => {
      // e.g. `Authorization: Basic ...` carries no queue token.
      authManager.setQueueACL('public-bearer-queue', {
        allowSend: ['anonymous'],
        allowReceive: [],
        allowAdmin: [],
      });
      const middleware = authManager.requireSendPermission();

      const req = {
        params: { queueName: 'public-bearer-queue' },
        header: (name: string) =>
          name === 'Authorization' ? 'Basic dXNlcjpwYXNz' : undefined,
      } as unknown as Request;

      const { res, statusCode } = mkRes();
      let nextCalled = false;
      middleware(req, res, (() => {
        nextCalled = true;
      }) as unknown as NextFunction);

      expect(nextCalled).toBe(false);
      expect(statusCode()).toBe(401);
    });

    it('returns 401 Unauthorized when Authorization is "Bearer " with an empty payload', () => {
      // `Bearer ` (prefix matches, body empty) gives `substring(7) === ''`,
      // which is FALSY. The middleware's `if (!token)` guard then short-
      // circuits to 401 Unauthorized rather than running the ACL check
      // (or falling through to the 'anonymous' default — which is only
      // returned when no Authorization header matched the Bearer prefix
      // at all). Pin this contract so a refactor that switches to
      // `token == null` or coerces empty-Bearer to 'anonymous' is an
      // intentional change to the auth surface.
      authManager.setQueueACL('strict-bearer-queue', {
        allowSend: ['real-tok'],
        allowReceive: [],
        allowAdmin: [],
      });
      const middleware = authManager.requireSendPermission();

      const req = {
        params: { queueName: 'strict-bearer-queue' },
        header: (name: string) =>
          name === 'Authorization' ? 'Bearer ' : undefined,
      } as unknown as Request;

      const { res, statusCode, jsonBody } = mkRes();
      let nextCalled = false;
      middleware(req, res, (() => {
        nextCalled = true;
      }) as unknown as NextFunction);

      expect(nextCalled).toBe(false);
      expect(statusCode()).toBe(401);
      expect((jsonBody() as { error: string }).error).toBe('Unauthorized');
    });

    it('prefers X-API-Key over Authorization: Bearer when both headers are present', () => {
      // Pins today's order in extractToken: X-API-Key wins. ACL only
      // allowlists the X-API-Key value, NOT the Bearer payload — if the
      // middleware were to fall through to Bearer instead, the request
      // would be denied. Test passes only when X-API-Key is consulted
      // first.
      authManager.setQueueACL('precedence-queue', {
        allowSend: ['from-x-api-key'],
        allowReceive: [],
        allowAdmin: [],
      });
      const middleware = authManager.requireSendPermission();

      const req = {
        params: { queueName: 'precedence-queue' },
        header: (name: string) => {
          if (name === 'X-API-Key') return 'from-x-api-key';
          if (name === 'Authorization') return 'Bearer from-bearer';
          return undefined;
        },
      } as unknown as Request;

      const { res } = mkRes();
      let nextCalled = false;
      middleware(req, res, (() => {
        nextCalled = true;
      }) as unknown as NextFunction);

      expect(nextCalled).toBe(true);
    });
  });

  describe('permission separation', () => {
    it('should enforce separate send/receive/admin permissions', async () => {
      authManager.setQueueACL('multi-role-queue', {
        allowSend: ['sender-token'],
        allowReceive: ['receiver-token'],
        allowAdmin: ['admin-token'],
      });

      // Sender can send but not receive or admin
      const sendMiddleware = authManager.requireSendPermission();
      const receiveMiddleware = authManager.requireReceivePermission();
      const adminMiddleware = authManager.requireAdminPermission();

      const senderReq = {
        params: { queueName: 'multi-role-queue' },
        header: (name: string) => (name === 'X-API-Key' ? 'sender-token' : undefined),
      } as unknown as Request;

      // Send allowed
      let nextCalled = false;
      const next1 = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;
      sendMiddleware(senderReq, {} as Response, next1);
      expect(nextCalled).toBe(true);

      // Receive denied
      let receiveStatus = 0;
      const receiveRes = {
        status: (code: number) => {
          receiveStatus = code;
          return receiveRes;
        },
        json: () => receiveRes,
      } as unknown as Response;
      receiveMiddleware(senderReq, receiveRes, () => {});
      expect(receiveStatus).toBe(403);

      // Admin denied
      let adminStatus = 0;
      const adminRes = {
        status: (code: number) => {
          adminStatus = code;
          return adminRes;
        },
        json: () => adminRes,
      } as unknown as Response;
      adminMiddleware(senderReq, adminRes, () => {});
      expect(adminStatus).toBe(403);
    });
  });

  describe('operator admin token', () => {
    const run = (mw: ReturnType<AuthManager['requireGlobalAdmin']>, queueName: string | undefined, token?: string) => {
      let status = 0;
      const res = {
        status: (code: number) => {
          status = code;
          return res;
        },
        json: () => res,
      } as unknown as Response;
      let nextCalled = false;
      const req = {
        params: queueName ? { queueName } : {},
        path: '/x',
        header: (name: string) => (name === 'X-API-Key' ? token : undefined),
      } as unknown as Request;
      mw(req, res, (() => {
        nextCalled = true;
      }) as unknown as NextFunction);
      return { status, nextCalled };
    };

    const auth = new AuthManager({ enabled: true, adminToken: 'op-token' });

    it('requireGlobalAdmin: 401 without a token, 403 with the wrong one, next with the right one', () => {
      expect(run(auth.requireGlobalAdmin(), undefined).status).toBe(401);
      expect(run(auth.requireGlobalAdmin(), undefined, 'nope').status).toBe(403);
      expect(run(auth.requireGlobalAdmin(), undefined, 'op-token').nextCalled).toBe(true);
    });

    it('requireGlobalAdmin denies everyone when no admin token is configured', () => {
      const noAdmin = new AuthManager({ enabled: true });
      expect(run(noAdmin.requireGlobalAdmin(), undefined, 'op-token').status).toBe(403);
    });

    it('passes queue admin checks on queues with no ACL, but not send or receive', () => {
      expect(run(auth.requireAdminPermission(), 'no-acl', 'op-token').nextCalled).toBe(true);
      expect(run(auth.requireSendPermission(), 'no-acl', 'op-token').status).toBe(403);
      expect(run(auth.requireReceivePermission(), 'no-acl', 'op-token').status).toBe(403);
    });
  });

  describe('token values are never logged', () => {
    it('ACL set and permission denials log no token', () => {
      // logger is a Proxy over the pino instance, so jest.spyOn recurses.
      // Shadow the methods on the target instead and remove them after.
      const calls: unknown[] = [];
      const target = logger as unknown as Record<string, unknown>;
      target.info = (...args: unknown[]) => calls.push(['info', ...args]);
      target.warn = (...args: unknown[]) => calls.push(['warn', ...args]);
      try {
        const auth = new AuthManager({ enabled: true, adminToken: 'op-secret' });
        auth.setQueueACL('q', { allowSend: ['send-secret'], allowReceive: ['recv-secret'], allowAdmin: ['adm-secret'] });
        const res = { status: () => res, json: () => res } as unknown as Response;
        const req = {
          params: { queueName: 'q' },
          path: '/x',
          header: (name: string) => (name === 'X-API-Key' ? 'caller-secret' : undefined),
        } as unknown as Request;
        const next = (() => {}) as unknown as NextFunction;
        auth.requireSendPermission()(req, res, next);
        auth.requireReceivePermission()(req, res, next);
        auth.requireAdminPermission()(req, res, next);
        auth.requireGlobalAdmin()(req, res, next);
        expect(calls.some((c) => (c as unknown[])[0] === 'warn')).toBe(true);
        expect(JSON.stringify(calls)).not.toMatch(/secret/);
      } finally {
        delete target.info;
        delete target.warn;
      }
    });
  });
});

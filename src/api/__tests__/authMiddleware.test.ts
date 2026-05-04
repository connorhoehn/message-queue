// Unit tests for auth middleware

import { AuthManager } from '../authMiddleware.js';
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

    it('should allow requests when no ACL configured for queue', async () => {
      const middleware = authManager.requireSendPermission();

      const req = {
        params: { queueName: 'no-acl-queue' },
        header: () => 'any-token',
      } as unknown as Request;

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);
      expect(nextCalled).toBe(true);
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

    it('should use "anonymous" token when X-API-Key header absent', async () => {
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

      const res = {} as Response;
      let nextCalled = false;
      const next = (() => {
        nextCalled = true;
      }) as unknown as NextFunction;

      middleware(req, res, next);
      expect(nextCalled).toBe(true);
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
});

import { jest } from '@jest/globals';
import { createQueueRoutes } from '../routes.js';
import type { QueueService } from '../../services/QueueService.js';
import type { QuotaEnforcer } from '../quotaMiddleware.js';
import type { AuthManager } from '../authMiddleware.js';
import {
  CrossDCReplicationService,
  ReplicationAlreadyRunningError,
  pairKey,
  type ReplicationPair,
  type ReplicationStatus,
} from '../../services/CrossDCReplication.js';
import { auditLog } from '../../services/AuditLog.js';
import type { Request, Response, NextFunction } from 'express';

const noop = (_req: Request, _res: Response, next: NextFunction) => next();

const mockQueueService = {
  createQueue: jest.fn(),
  deleteQueue: jest.fn(),
  listQueuesAsync: jest.fn(),
  getQueueAttributes: jest.fn(),
  sendMessage: jest.fn(),
  sendMessageBatch: jest.fn(),
  receiveMessage: jest.fn(),
  deleteMessage: jest.fn(),
  changeMessageVisibility: jest.fn(),
  purgeQueue: jest.fn(),
  inspectDLQ: jest.fn(),
  purgeDLQ: jest.fn(),
  redriveMessageById: jest.fn(),
} as unknown as QueueService;

const mockQuotaEnforcer = {
  sendQuotaCheck: jest.fn(() => noop),
  receiveQuotaCheck: jest.fn(() => noop),
  clearQuota: jest.fn(),
  setQuota: jest.fn(),
} as unknown as QuotaEnforcer;

const mockAuthManager = {
  requireAdminPermission: jest.fn(() => noop),
  requireSendPermission: jest.fn(() => noop),
  requireReceivePermission: jest.fn(() => noop),
  requireGlobalAdmin: jest.fn(() => noop),
  queueVisibility: jest.fn(() => () => true),
  checkQueuePermission: jest.fn(() => noop),
  setACL: jest.fn(),
  clearACL: jest.fn(),
} as unknown as AuthManager;

describe('Queue Routes', () => {
  let router: any;
  let mockReq: Partial<Request>;
  let mockRes: Partial<Response>;
  let mockNext: jest.MockedFunction<NextFunction>;
  let statusMock: jest.MockedFunction<any>;
  let jsonMock: jest.MockedFunction<any>;

  beforeAll(() => {
    router = createQueueRoutes(mockQueueService, mockQuotaEnforcer, mockAuthManager);
  });

  beforeEach(() => {
    jest.clearAllMocks();

    mockReq = {
      body: {},
      params: {},
      query: {},
      headers: {},
    };

    jsonMock = jest.fn();
    statusMock = jest.fn().mockReturnValue({ json: jsonMock });

    mockRes = {
      status: statusMock,
      json: jsonMock,
      send: jest.fn(),
    };

    mockNext = jest.fn();

    // Re-wire mocks after clearAllMocks resets return values
    (mockAuthManager.requireAdminPermission as jest.MockedFunction<any>).mockReturnValue(noop);
    (mockAuthManager.requireGlobalAdmin as jest.MockedFunction<any>).mockReturnValue(noop);
    (mockAuthManager.requireSendPermission as jest.MockedFunction<any>).mockReturnValue(noop);
    (mockAuthManager.requireReceivePermission as jest.MockedFunction<any>).mockReturnValue(noop);
    (mockAuthManager.requireGlobalAdmin as jest.MockedFunction<any>).mockReturnValue(noop);
    (mockAuthManager.queueVisibility as jest.MockedFunction<any>).mockReturnValue(() => true);
    (mockQuotaEnforcer.sendQuotaCheck as jest.MockedFunction<any>).mockReturnValue(noop);
    (mockQuotaEnforcer.receiveQuotaCheck as jest.MockedFunction<any>).mockReturnValue(noop);
  });

  describe('POST /queues - Create Queue', () => {
    it('should create queue with valid request', async () => {
      (mockQueueService.createQueue as jest.MockedFunction<any>).mockResolvedValue({
        queue_url: 'http://localhost:3000/queues/test-queue',
        queue_arn: 'arn:mq:test-queue',
      });

      mockReq.body = {
        queue_name: 'test-queue',
        configuration: { fifo_queue: false },
      };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues' && layer.route?.methods?.post
      ) as any)?.route?.stack.at(-1)?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.createQueue).toHaveBeenCalledWith(mockReq.body);
      expect(mockRes.status).toHaveBeenCalledWith(201);
      expect(mockRes.json).toHaveBeenCalledWith({
        queue_url: 'http://localhost:3000/queues/test-queue',
        queue_arn: 'arn:mq:test-queue',
      });
    });

    it('should handle service errors', async () => {
      (mockQueueService.createQueue as jest.MockedFunction<any>).mockRejectedValue(new Error('Queue already exists'));

      mockReq.body = { queue_name: 'test-queue' };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues' && layer.route?.methods?.post
      ) as any)?.route?.stack.at(-1)?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockNext).toHaveBeenCalledWith(expect.any(Error));
    });
  });

  describe('GET /queues - List Queues', () => {
    it('should list all queues', async () => {
      (mockQueueService.listQueuesAsync as jest.MockedFunction<any>).mockResolvedValue(['queue1', 'queue2']);
      mockReq.query = {};

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues' && layer.route?.methods?.get
      ) as any)?.route?.stack.at(-1)?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.listQueuesAsync).toHaveBeenCalledWith(undefined);
      expect(mockRes.json).toHaveBeenCalledWith({ queues: ['queue1', 'queue2'] });
    });

    it('should filter queues by prefix', async () => {
      (mockQueueService.listQueuesAsync as jest.MockedFunction<any>).mockResolvedValue(['test-queue1', 'test-queue2']);
      mockReq.query = { prefix: 'test-' };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues' && layer.route?.methods?.get
      ) as any)?.route?.stack.at(-1)?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.listQueuesAsync).toHaveBeenCalledWith('test-');
    });
  });

  describe('DELETE /queues/:queueName - Delete Queue', () => {
    it('should delete queue', async () => {
      (mockQueueService.deleteQueue as jest.MockedFunction<any>).mockResolvedValue({ success: true });
      mockReq.params = { queueName: 'test-queue' };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues/:queueName' && layer.route?.methods?.delete
      ) as any)?.route?.stack[1]?.handle; // [0] is auth middleware

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.deleteQueue).toHaveBeenCalledWith({
        queue_name: 'test-queue',
      });
      expect(mockRes.json).toHaveBeenCalledWith({ success: true });
    });

    it('should wire auth middleware into the delete-queue route', () => {
      // The delete-queue route has 2 handlers: [0] auth, [1] business logic.
      const layer = router.stack.find((l: any) =>
        l.route?.path === '/queues/:queueName' && l.route?.methods?.delete
      );
      expect(layer?.route?.stack).toHaveLength(2);
    });
  });

  describe('POST /queues/:queueName/messages - Send Message', () => {
    it('should send message with valid request', async () => {
      (mockQueueService.sendMessage as jest.MockedFunction<any>).mockResolvedValue({
        message_id: 'msg-123',
        md5_of_message_body: 'abc123',
      });

      mockReq.params = { queueName: 'test-queue' };
      mockReq.body = { message_body: 'Hello' };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues/:queueName/messages' && layer.route?.methods?.post
      ) as any)?.route?.stack[2]?.handle; // [0] is auth, [1] is quota

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.sendMessage).toHaveBeenCalledWith({
        queue_name: 'test-queue',
        message_body: 'Hello',
      });
      expect(mockRes.status).toHaveBeenCalledWith(201);
    });
  });

  describe('GET /queues/:queueName/messages - Receive Message', () => {
    it('should receive messages', async () => {
      (mockQueueService.receiveMessage as jest.MockedFunction<any>).mockResolvedValue({
        messages: [{
          message_id: 'msg-123',
          body: 'Hello',
          receipt_handle: 'receipt-123',
          attributes: {},
          system_attributes: {},
          md5_of_body: 'abc',
          sent_timestamp: '123',
          approximate_receive_count: 1,
        }],
      });

      mockReq.params = { queueName: 'test-queue' };
      mockReq.query = { max_number_of_messages: '1' };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues/:queueName/messages' && layer.route?.methods?.get
      ) as any)?.route?.stack[2]?.handle; // [0] is auth, [1] is quota

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.receiveMessage).toHaveBeenCalled();
      expect(mockRes.json).toHaveBeenCalledWith(expect.objectContaining({
        messages: expect.any(Array),
      }));
    });
  });

  describe('DELETE /queues/:queueName/messages/:receiptHandle - Delete Message', () => {
    it('should delete message', async () => {
      (mockQueueService.deleteMessage as jest.MockedFunction<any>).mockResolvedValue({ success: true });

      mockReq.params = { queueName: 'test-queue', receiptHandle: 'receipt-123' };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues/:queueName/messages/:receiptHandle' &&
        layer.route?.methods?.delete
      ) as any)?.route?.stack[1]?.handle; // [0] enforces receive permission

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.deleteMessage).toHaveBeenCalledWith({
        queue_name: 'test-queue',
        receipt_handle: 'receipt-123',
      });
    });
  });
});

// hub#1011 — cross-DC replication HTTP control plane direct unit coverage.
// Covers resolveReplicationPair validation, start/stop/status lifecycle
// branches, the audit-only-when-active gate on stop, and the optional
// selector branches on the status endpoint. Routes are auth-gated via
// requireAdminPermission(); the mock returns a noop, so we exercise the
// business handler at route.stack[1].
describe('Cross-DC Replication Routes', () => {
  const pairA: ReplicationPair = {
    source_cluster_id: 'dc-east',
    target_cluster_id: 'dc-west',
    target_base_url: 'http://dc-west.example/mq',
    queues: ['orders'],
    policy: { name: 'async' },
  };
  const pairB: ReplicationPair = {
    source_cluster_id: 'dc-east',
    target_cluster_id: 'dc-eu',
    target_base_url: 'http://dc-eu.example/mq',
    queues: ['orders', 'shipments'],
  };
  const keyA = pairKey(pairA);
  const keyB = pairKey(pairB);

  function makeServiceMock(pair: ReplicationPair, opts: { active?: boolean } = {}) {
    const status: ReplicationStatus = {
      source_cluster_id: pair.source_cluster_id,
      target_cluster_id: pair.target_cluster_id,
      active: opts.active ?? false,
      policy: pair.policy,
      queues: pair.queues,
      lag_ms: 0,
      last_mutation_at: null,
      stats: [],
    };
    return {
      startReplication: jest.fn(async () => ({ ...status, active: true })),
      stopReplication: jest.fn(async () => ({ ...status, active: false })),
      getReplicationStatusWithLag: jest.fn(async () => status),
      isActive: jest.fn(() => opts.active ?? false),
      getPair: jest.fn(() => pair),
    } as unknown as CrossDCReplicationService & {
      startReplication: jest.Mock;
      stopReplication: jest.Mock;
      getReplicationStatusWithLag: jest.Mock;
      isActive: jest.Mock;
      getPair: jest.Mock;
    };
  }

  let router: any;
  let serviceA: ReturnType<typeof makeServiceMock>;
  let serviceB: ReturnType<typeof makeServiceMock>;
  let mockReq: Partial<Request>;
  let mockRes: Partial<Response>;
  let mockNext: jest.MockedFunction<NextFunction>;
  let statusMock: jest.MockedFunction<any>;
  let jsonMock: jest.MockedFunction<any>;
  let auditSpy: jest.SpiedFunction<typeof auditLog.log>;

  function findHandler(path: string, method: 'post' | 'get') {
    return (router.stack.find((l: any) =>
      l.route?.path === path && l.route?.methods?.[method],
    ) as any)?.route?.stack[1]?.handle;
  }

  beforeEach(() => {
    jest.clearAllMocks();
    serviceA = makeServiceMock(pairA, { active: false });
    serviceB = makeServiceMock(pairB, { active: true });
    const replicationServices = new Map<string, CrossDCReplicationService>([
      [keyA, serviceA],
      [keyB, serviceB],
    ]);
    router = createQueueRoutes(mockQueueService, mockQuotaEnforcer, mockAuthManager, {
      replicationServices,
    });
    (mockAuthManager.requireAdminPermission as jest.MockedFunction<any>).mockReturnValue(noop);

    mockReq = { body: {}, params: {}, query: {}, headers: {} };
    jsonMock = jest.fn();
    statusMock = jest.fn().mockReturnValue({ json: jsonMock });
    mockRes = { status: statusMock, json: jsonMock, send: jest.fn() };
    mockNext = jest.fn();
    auditSpy = jest.spyOn(auditLog, 'log').mockReturnValue(undefined);
  });

  afterEach(() => {
    auditSpy.mockRestore();
  });

  describe('resolveReplicationPair validation (via /admin/replication/start)', () => {
    it('rejects non-object body with 400', async () => {
      mockReq.body = null;
      await findHandler('/admin/replication/start', 'post')(mockReq, mockRes, mockNext);
      expect(statusMock).toHaveBeenCalledWith(400);
      expect(jsonMock).toHaveBeenCalledWith({
        error: 'Request body must include source_cluster_id and target_cluster_id',
      });
      expect(serviceA.startReplication).not.toHaveBeenCalled();
    });

    it('rejects missing source_cluster_id with 400', async () => {
      mockReq.body = { target_cluster_id: 'dc-west' };
      await findHandler('/admin/replication/start', 'post')(mockReq, mockRes, mockNext);
      expect(statusMock).toHaveBeenCalledWith(400);
      expect(jsonMock).toHaveBeenCalledWith({ error: 'source_cluster_id is required' });
    });

    it('rejects missing target_cluster_id with 400', async () => {
      mockReq.body = { source_cluster_id: 'dc-east' };
      await findHandler('/admin/replication/start', 'post')(mockReq, mockRes, mockNext);
      expect(statusMock).toHaveBeenCalledWith(400);
      expect(jsonMock).toHaveBeenCalledWith({ error: 'target_cluster_id is required' });
    });

    it('rejects unknown pair with 400 echoing the key', async () => {
      mockReq.body = { source_cluster_id: 'dc-east', target_cluster_id: 'dc-nowhere' };
      await findHandler('/admin/replication/start', 'post')(mockReq, mockRes, mockNext);
      expect(statusMock).toHaveBeenCalledWith(400);
      expect(jsonMock).toHaveBeenCalledWith({
        error: 'Unknown replication pair: dc-east:dc-nowhere',
      });
    });
  });

  describe('POST /admin/replication/start', () => {
    it('starts replication, emits audit, and returns status', async () => {
      mockReq.body = { source_cluster_id: 'dc-east', target_cluster_id: 'dc-west' };
      await findHandler('/admin/replication/start', 'post')(mockReq, mockRes, mockNext);
      expect(serviceA.startReplication).toHaveBeenCalledTimes(1);
      expect(auditSpy).toHaveBeenCalledWith(expect.objectContaining({
        operation: 'replication.start',
        target_resource: `pair=${keyA}`,
        new_value: { policy: pairA.policy, queues: pairA.queues },
      }));
      expect(jsonMock).toHaveBeenCalledWith(expect.objectContaining({ active: true }));
    });

    it('returns 409 when service throws ReplicationAlreadyRunningError', async () => {
      serviceA.startReplication.mockRejectedValueOnce(
        new ReplicationAlreadyRunningError(keyA),
      );
      mockReq.body = { source_cluster_id: 'dc-east', target_cluster_id: 'dc-west' };
      await findHandler('/admin/replication/start', 'post')(mockReq, mockRes, mockNext);
      expect(statusMock).toHaveBeenCalledWith(409);
      expect(jsonMock).toHaveBeenCalledWith({ error: expect.stringContaining(keyA) });
      expect(auditSpy).not.toHaveBeenCalled();
    });

    it('forwards unexpected service errors to next(err)', async () => {
      const boom = new Error('transport down');
      serviceA.startReplication.mockRejectedValueOnce(boom);
      mockReq.body = { source_cluster_id: 'dc-east', target_cluster_id: 'dc-west' };
      await findHandler('/admin/replication/start', 'post')(mockReq, mockRes, mockNext);
      expect(mockNext).toHaveBeenCalledWith(boom);
      expect(auditSpy).not.toHaveBeenCalled();
    });
  });

  describe('POST /admin/replication/stop', () => {
    it('emits replication.stop audit when the pair was active', async () => {
      mockReq.body = { source_cluster_id: 'dc-east', target_cluster_id: 'dc-eu' };
      await findHandler('/admin/replication/stop', 'post')(mockReq, mockRes, mockNext);
      expect(serviceB.stopReplication).toHaveBeenCalledTimes(1);
      expect(auditSpy).toHaveBeenCalledWith(expect.objectContaining({
        operation: 'replication.stop',
        target_resource: `pair=${keyB}`,
        old_value: { policy: pairB.policy, queues: pairB.queues },
      }));
      expect(jsonMock).toHaveBeenCalled();
    });

    it('does NOT emit audit when the pair was already inactive', async () => {
      mockReq.body = { source_cluster_id: 'dc-east', target_cluster_id: 'dc-west' };
      await findHandler('/admin/replication/stop', 'post')(mockReq, mockRes, mockNext);
      expect(serviceA.stopReplication).toHaveBeenCalledTimes(1);
      expect(auditSpy).not.toHaveBeenCalled();
      expect(jsonMock).toHaveBeenCalled();
    });

    it('forwards service errors to next(err)', async () => {
      const boom = new Error('shutdown failed');
      serviceB.stopReplication.mockRejectedValueOnce(boom);
      mockReq.body = { source_cluster_id: 'dc-east', target_cluster_id: 'dc-eu' };
      await findHandler('/admin/replication/stop', 'post')(mockReq, mockRes, mockNext);
      expect(mockNext).toHaveBeenCalledWith(boom);
    });
  });

  describe('GET /admin/replication/status', () => {
    it('returns all configured pairs when no selector is given', async () => {
      mockReq.query = {};
      await findHandler('/admin/replication/status', 'get')(mockReq, mockRes, mockNext);
      expect(serviceA.getReplicationStatusWithLag).toHaveBeenCalledTimes(1);
      expect(serviceB.getReplicationStatusWithLag).toHaveBeenCalledTimes(1);
      const payload = jsonMock.mock.calls[0][0] as { pairs: ReplicationStatus[] };
      expect(payload.pairs).toHaveLength(2);
    });

    it('returns the single pair when both selectors resolve a known pair', async () => {
      mockReq.query = { source_cluster_id: 'dc-east', target_cluster_id: 'dc-eu' };
      await findHandler('/admin/replication/status', 'get')(mockReq, mockRes, mockNext);
      expect(serviceB.getReplicationStatusWithLag).toHaveBeenCalledTimes(1);
      expect(serviceA.getReplicationStatusWithLag).not.toHaveBeenCalled();
      const payload = jsonMock.mock.calls[0][0] as { pairs: ReplicationStatus[] };
      expect(payload.pairs).toHaveLength(1);
      expect(payload.pairs[0].target_cluster_id).toBe('dc-eu');
    });

    it('rejects unknown selector pair with 400', async () => {
      mockReq.query = { source_cluster_id: 'dc-east', target_cluster_id: 'dc-nowhere' };
      await findHandler('/admin/replication/status', 'get')(mockReq, mockRes, mockNext);
      expect(statusMock).toHaveBeenCalledWith(400);
      expect(jsonMock).toHaveBeenCalledWith({
        error: 'Unknown replication pair: dc-east:dc-nowhere',
      });
    });

    it('rejects partial selector (source only) with 400', async () => {
      mockReq.query = { source_cluster_id: 'dc-east' };
      await findHandler('/admin/replication/status', 'get')(mockReq, mockRes, mockNext);
      expect(statusMock).toHaveBeenCalledWith(400);
      expect(jsonMock).toHaveBeenCalledWith({
        error: 'Both source_cluster_id and target_cluster_id must be provided together',
      });
    });

    it('rejects partial selector (target only) with 400', async () => {
      mockReq.query = { target_cluster_id: 'dc-west' };
      await findHandler('/admin/replication/status', 'get')(mockReq, mockRes, mockNext);
      expect(statusMock).toHaveBeenCalledWith(400);
      expect(jsonMock).toHaveBeenCalledWith({
        error: 'Both source_cluster_id and target_cluster_id must be provided together',
      });
    });
  });
});

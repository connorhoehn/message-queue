import { createQueueRoutes } from '../routes.js';
import type { QueueService } from '../../services/QueueService.js';
import type { QuotaEnforcer } from '../quotaMiddleware.js';
import type { AuthManager } from '../authMiddleware.js';
import type { Request, Response, NextFunction } from 'express';

// Simple mock function creator
const createMock = () => {
  const fn: any = (...args: any[]) => typeof fn._mockFactory === "function" ? fn._mockFactory() : fn._mockReturnValue;
  fn._mockReturnValue = undefined;
  fn.mockResolvedValue = (val: any) => { fn._mockReturnValue = Promise.resolve(val); return fn; };
  fn._mockFactory = undefined;
  fn.mockRejectedValue = (val: any) => { fn._mockFactory = () => Promise.reject(val); fn._mockReturnValue = undefined; return fn; };
  fn.mockReturnValue = (val: any) => { fn._mockReturnValue = val; return fn; };
  fn.mock = { calls: [] };
  const original = fn;
  const wrapped = (...args: any[]) => { wrapped.mock.calls.push(args); return original(...args); };
  Object.assign(wrapped, fn);
  return wrapped;
};

// Mock implementations
const mockQueueService: any = {
  createQueue: createMock(),
  deleteQueue: createMock(),
  listQueues: createMock(),
  getQueueAttributes: createMock(),
  sendMessage: createMock(),
  sendMessageBatch: createMock(),
  receiveMessage: createMock(),
  deleteMessage: createMock(),
  changeMessageVisibility: createMock(),
  purgeQueue: createMock(),
  inspectDLQ: createMock(),
  purgeDLQ: createMock(),
  redriveMessageById: createMock(),
};

const mockQuotaEnforcer: QuotaEnforcer = {
  limitSendRate: () => (req: Request, res: Response, next: NextFunction) => next(),
  limitReceiveRate: () => (req: Request, res: Response, next: NextFunction) => next(),
  clearQuota: createMock(),
  setQuota: createMock(),
} as any;

const mockAuthManager: AuthManager = {
  requireAdminPermission: () => (req: Request, res: Response, next: NextFunction) => next(),
  checkQueuePermission: () => (req: Request, res: Response, next: NextFunction) => next(),
  setACL: createMock(),
  clearACL: createMock(),
} as any;

describe('Queue Routes', () => {
  let mockReq: Partial<Request>;
  let mockRes: Partial<Response>;
  let mockNext: any;
  let statusMock: any;
  let jsonMock: any;

  beforeEach(() => {
    mockReq = {
      body: {},
      params: {},
      query: {},
    };

    statusMock = createMock();
    jsonMock = createMock();
    statusMock.mockReturnValue({ json: jsonMock });

    mockRes = {
      status: statusMock,
      json: jsonMock,
      send: createMock(),
    };

    mockNext = createMock();
  });

  describe('POST /queues - Create Queue', () => {
    it('should create queue with valid request', async () => {
      mockQueueService.createQueue.mockResolvedValue({
        queue_url: 'http://localhost:3000/queues/test-queue',
        queue_arn: 'arn:mq:test-queue',
      });

      mockReq.body = {
        queue_name: 'test-queue',
        configuration: { fifo_queue: false },
      };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues' && layer.route?.methods?.post
      ) as any)?.route?.stack[0]?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.createQueue).toHaveBeenCalledWith(mockReq.body);
      expect(mockRes.status).toHaveBeenCalledWith(201);
      expect(mockRes.json).toHaveBeenCalledWith({
        queue_url: 'http://localhost:3000/queues/test-queue',
        queue_arn: 'arn:mq:test-queue',
      });
    });

    it('should handle service errors', async () => {
      mockQueueService.createQueue.mockRejectedValue(new Error('Queue already exists'));

      mockReq.body = { queue_name: 'test-queue' };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues' && layer.route?.methods?.post
      ) as any)?.route?.stack[0]?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockNext).toHaveBeenCalledWith(expect.any(Error));
    });
  });

  describe('GET /queues - List Queues', () => {
    it('should list all queues', async () => {
      mockQueueService.listQueues.mockReturnValue(['queue1', 'queue2']);
      mockReq.query = {};

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues' && layer.route?.methods?.get
      ) as any)?.route?.stack[0]?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.listQueues).toHaveBeenCalledWith(undefined);
      expect(mockRes.json).toHaveBeenCalledWith({ queues: ['queue1', 'queue2'] });
    });

    it('should filter queues by prefix', async () => {
      mockQueueService.listQueues.mockReturnValue(['test-queue1', 'test-queue2']);
      mockReq.query = { prefix: 'test-' };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues' && layer.route?.methods?.get
      ) as any)?.route?.stack[0]?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.listQueues).toHaveBeenCalledWith('test-');
    });
  });

  describe('DELETE /queues/:queueName - Delete Queue', () => {
    it('should delete queue', async () => {
      mockQueueService.deleteQueue.mockResolvedValue({ success: true });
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

    it('should call auth middleware', () => {
      expect(mockAuthManager.requireAdminPermission).toHaveBeenCalled();
    });
  });

  describe('POST /queues/:queueName/messages - Send Message', () => {
    it('should send message with valid request', async () => {
      mockQueueService.sendMessage.mockResolvedValue({
        message_id: 'msg-123',
        md5_of_message_body: 'abc123',
      });

      mockReq.params = { queueName: 'test-queue' };
      mockReq.body = { message_body: 'Hello' };

      // Find send message handler
      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues/:queueName/messages' && layer.route?.methods?.post
      ) as any)?.route?.stack[1]?.handle; // [0] is rate limit middleware

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.sendMessage).toHaveBeenCalledWith({
        queue_name: 'test-queue',
        message_body: 'Hello',
      });
      expect(mockRes.status).toHaveBeenCalledWith(200);
    });
  });

  describe('GET /queues/:queueName/messages - Receive Message', () => {
    it('should receive messages', async () => {
      mockQueueService.receiveMessage.mockResolvedValue({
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
      ) as any)?.route?.stack[1]?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.receiveMessage).toHaveBeenCalled();
      expect(mockRes.json).toHaveBeenCalledWith(expect.objectContaining({
        messages: expect.any(Array),
      }));
    });
  });

  describe('DELETE /queues/:queueName/messages/:receiptHandle - Delete Message', () => {
    it('should delete message', async () => {
      mockQueueService.deleteMessage.mockResolvedValue({ success: true });

      mockReq.params = { queueName: 'test-queue', receiptHandle: 'receipt-123' };

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues/:queueName/messages/:receiptHandle' &&
        layer.route?.methods?.delete
      ) as any)?.route?.stack[0]?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.deleteMessage).toHaveBeenCalledWith({
        queue_name: 'test-queue',
        receipt_handle: 'receipt-handle:receipt-123',
      });
    });
  });
});

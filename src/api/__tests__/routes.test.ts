import { jest } from '@jest/globals';
import { createQueueRoutes } from '../routes.js';
import type { QueueService } from '../../services/QueueService.js';
import type { QuotaEnforcer } from '../quotaMiddleware.js';
import type { AuthManager } from '../authMiddleware.js';
import type { Request, Response, NextFunction } from 'express';

const noop = (_req: Request, _res: Response, next: NextFunction) => next();

const mockQueueService = {
  createQueue: jest.fn(),
  deleteQueue: jest.fn(),
  listQueues: jest.fn(),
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
    (mockAuthManager.requireSendPermission as jest.MockedFunction<any>).mockReturnValue(noop);
    (mockAuthManager.requireReceivePermission as jest.MockedFunction<any>).mockReturnValue(noop);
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
      (mockQueueService.createQueue as jest.MockedFunction<any>).mockRejectedValue(new Error('Queue already exists'));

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
      (mockQueueService.listQueues as jest.MockedFunction<any>).mockReturnValue(['queue1', 'queue2']);
      mockReq.query = {};

      const handler = (router.stack.find((layer: any) =>
        layer.route?.path === '/queues' && layer.route?.methods?.get
      ) as any)?.route?.stack[0]?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.listQueues).toHaveBeenCalledWith(undefined);
      expect(mockRes.json).toHaveBeenCalledWith({ queues: ['queue1', 'queue2'] });
    });

    it('should filter queues by prefix', async () => {
      (mockQueueService.listQueues as jest.MockedFunction<any>).mockReturnValue(['test-queue1', 'test-queue2']);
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
      ) as any)?.route?.stack[0]?.handle;

      await handler(mockReq, mockRes, mockNext);

      expect(mockQueueService.deleteMessage).toHaveBeenCalledWith({
        queue_name: 'test-queue',
        receipt_handle: 'receipt-123',
      });
    });
  });
});

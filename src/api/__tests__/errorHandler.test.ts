import { errorHandler } from '../errorHandler.js';
import { ValidationException } from '../validation.js';
import type { Request, Response, NextFunction } from 'express';

describe('errorHandler', () => {
  let mockRequest: Partial<Request>;
  let mockResponse: Partial<Response>;
  let mockNext: NextFunction;
  let statusCalls: number[];
  let jsonCalls: any[];

  beforeEach(() => {
    mockRequest = {};
    statusCalls = [];
    jsonCalls = [];

    const jsonMock = (data: any) => {
      jsonCalls.push(data);
      return mockResponse;
    };

    const statusMock = (code: number) => {
      statusCalls.push(code);
      return { json: jsonMock };
    };

    mockResponse = {
      status: statusMock as any,
    };
    mockNext = (() => {}) as NextFunction;
  });

  it('should map ValidationException to 400', () => {
    const error = new ValidationException([
      { field: 'test_field', message: 'test error' },
    ]);

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(400);
    expect(jsonCalls[0]).toEqual({
      error_code: 'ValidationException',
      error_message: 'Validation failed',
      errors: [{ field: 'test_field', message: 'test error' }],
    });
  });

  it('should map "does not exist" to 404', () => {
    const error = new Error('Queue does not exist');

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(404);
    expect(jsonCalls[0]).toEqual({
      error_code: 'QueueDoesNotExist',
      error_message: 'Queue does not exist',
    });
  });

  it('should map "already exists" to 409', () => {
    const error = new Error('Queue already exists');

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(409);
    expect(jsonCalls[0]).toEqual({
      error_code: 'QueueAlreadyExists',
      error_message: 'Queue already exists',
    });
  });

  it('should map "Invalid receipt handle" to 404', () => {
    const error = new Error('Invalid receipt handle');

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(404);
    expect(jsonCalls[0]).toEqual({
      error_code: 'InvalidReceiptHandle',
      error_message: 'Invalid receipt handle',
    });
  });

  it('should map an expired receipt handle to 410, not 500', () => {
    errorHandler(new Error('Receipt handle has expired'), mockRequest as Request, mockResponse as Response, mockNext);
    expect(statusCalls).toContain(410);
    expect(jsonCalls[0]).toEqual({
      error_code: 'ReceiptHandleExpired',
      error_message: 'Receipt handle has expired',
    });
  });

  it('should map a receipt handle that is no longer active to 409, not 500', () => {
    errorHandler(new Error('Receipt handle is no longer active for this message'),
      mockRequest as Request, mockResponse as Response, mockNext);
    expect(statusCalls).toContain(409);
    expect(jsonCalls[0]).toEqual({
      error_code: 'ReceiptHandleNotActive',
      error_message: 'Receipt handle is no longer active for this message',
    });
  });

  it('should map "exceeds max size" to 400', () => {
    const error = new Error('Message exceeds max size');

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(400);
    expect(jsonCalls[0]).toEqual({
      error_code: 'MessageTooLarge',
      error_message: 'Message exceeds max size',
    });
  });

  it('should map "Purge in progress" to 429', () => {
    const error = new Error('Purge in progress');

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(429);
    expect(jsonCalls[0]).toEqual({
      error_code: 'PurgeQueueInProgress',
      error_message: 'Purge in progress',
    });
  });

  it('should map "is required" to 400', () => {
    const error = new Error('queue_name is required');

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(400);
    expect(jsonCalls[0]).toEqual({
      error_code: 'InvalidParameterValue',
      error_message: 'queue_name is required',
    });
  });

  it('should map DuplicateMessage to 400', () => {
    const error = new Error('DuplicateMessage');

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(400);
    expect(jsonCalls[0]).toEqual({
      error_code: 'DuplicateMessage',
      error_message: 'DuplicateMessage',
    });
  });

  it('should map entity.too.large to 400', () => {
    const error = Object.assign(new Error('Request entity too large'), {
      type: 'entity.too.large',
    });

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(400);
    expect(jsonCalls[0]).toEqual({
      error_code: 'MessageTooLarge',
      error_message: 'Request body exceeds maximum allowed size',
    });
  });

  it('should map status 413 to 400', () => {
    const error = Object.assign(new Error('Payload too large'), {
      status: 413,
    });

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(400);
    expect(jsonCalls[0]).toEqual({
      error_code: 'MessageTooLarge',
      error_message: 'Request body exceeds maximum allowed size',
    });
  });

  it('should map unknown errors to 500', () => {
    const error = new Error('Unexpected error');

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(500);
    expect(jsonCalls[0]).toEqual({
      error_code: 'InternalError',
      error_message: 'Unexpected error',
    });
  });

  it('should include error message in response body', () => {
    const error = new Error('Test error message');

    errorHandler(error, mockRequest as Request, mockResponse as Response, mockNext);

    expect(jsonCalls[0]).toMatchObject({
      error_message: 'Test error message',
    });
  });

  it('should handle errors without message property', () => {
    const error = new Error();
    Object.defineProperty(error, 'message', { value: '', writable: true });

    errorHandler(error as any, mockRequest as Request, mockResponse as Response, mockNext);

    expect(statusCalls).toContain(500);
    expect(jsonCalls.length).toBeGreaterThan(0);
  });
});

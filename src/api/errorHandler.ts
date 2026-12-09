// Centralized error handler middleware

import type { Request, Response, NextFunction } from 'express';
import logger from '../logger.js';
import { ValidationException } from './validation.js';
import { DeliveryStoreError } from '../storage/delivery/DeliveryStore.js';

export function errorHandler(
  err: Error & { type?: string; status?: number },
  req: Request,
  res: Response,
  _next: NextFunction
): void {
  const params = (req.params ?? {}) as Record<string, string | undefined>;
  const body = (req.body ?? {}) as Record<string, unknown>;
  logger.error(
    {
      err,
      method: req.method,
      path: req.path,
      queueName:
        params.queueName ??
        (typeof body.queue_name === 'string' ? body.queue_name : undefined),
      messageId:
        params.messageId ??
        (typeof body.message_id === 'string' ? body.message_id : undefined),
    },
    'Request error',
  );

  // Handle Express body-parser errors
  if (err.type === 'entity.too.large' || err.status === 413) {
    res.status(400).json({
      error_code: 'MessageTooLarge',
      error_message: 'Request body exceeds maximum allowed size',
    });
    return;
  }

  // Handle validation errors
  if (err instanceof ValidationException) {
    res.status(400).json({
      error_code: 'ValidationException',
      error_message: 'Validation failed',
      errors: err.errors,
    });
    return;
  }

  // Map known errors to HTTP status codes
  if (err instanceof DeliveryStoreError) {
    const status = err.code === 'UnsupportedOperation' ? 501 : err.code === 'InvalidParameterValue' ? 400 : ['StaleQueue', 'StaleSubscription', 'StaleMember', 'SubscriptionConflict', 'LegacyHistory'].includes(err.code) ? 409 : 503;
    res.status(status).json({ error_code: err.code, error_message: err.message });
    return;
  }

  // Map known errors to HTTP status codes
  let statusCode = 500;
  let errorCode = 'InternalError';

  if (err.message.includes('Invalid receipt handle')) {
    statusCode = 404;
    errorCode = 'InvalidReceiptHandle';
  } else if (err.message.includes('Receipt handle has expired')) {
    // The lease lapsed; the message may already be with another consumer.
    // A client error, not a server fault: retrying the same handle never helps.
    statusCode = 410;
    errorCode = 'ReceiptHandleExpired';
  } else if (err.message.includes('Receipt handle is no longer active')) {
    // The handle was rotated out or the message was re-leased (REC-15).
    statusCode = 409;
    errorCode = 'ReceiptHandleNotActive';
  } else if (err.message.includes('does not exist')) {
    statusCode = 404;
    errorCode = 'QueueDoesNotExist';
  } else if (err.message.includes('already exists')) {
    statusCode = 409;
    errorCode = 'QueueAlreadyExists';
  } else if (err.message.includes('exceeds max size')) {
    statusCode = 400;
    errorCode = 'MessageTooLarge';
  } else if (err.message.includes('Purge in progress')) {
    statusCode = 429;
    errorCode = 'PurgeQueueInProgress';
  } else if (err.message.includes('is required')) {
    statusCode = 400;
    errorCode = 'InvalidParameterValue';
  } else if (err.message === 'DuplicateMessage') {
    statusCode = 400;
    errorCode = 'DuplicateMessage';
  } else if (err.message.includes('Schema validation failed') || err.message.startsWith('SchemaValidationError')) {
    statusCode = 400;
    errorCode = 'SchemaValidationError';
  }

  res.status(statusCode).json({
    error_code: errorCode,
    error_message: err.message,
  });
}

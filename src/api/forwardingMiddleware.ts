// Forwarding middleware — proxies queue operations to owning nodes
// When an HTTP request arrives at a non-owner node, transparently forward to the owner

import type { Request, Response, NextFunction } from 'express';
import type { QueueService } from '../services/QueueService.js';
import logger from '../logger.js';

export function createForwardingMiddleware(queueService: QueueService) {
  return async (req: Request, res: Response, next: NextFunction) => {
    // Extract queue name from params or body
    const queueName = req.params.queueName || req.body?.queue_name;

    if (!queueName) {
      // No queue name in request, can't forward - let it proceed
      return next();
    }

    // Check if we own this queue
    if (queueService.ownsQueue(queueName)) {
      // We own it, proceed with local handling
      return next();
    }

    // We don't own it - need to forward
    const ownerNodeId = queueService.getQueueOwner(queueName);
    if (!ownerNodeId) {
      return res.status(503).json({
        error: `No owner found for queue ${queueName}`,
        queue_name: queueName,
      });
    }

    try {
      // Build request payload from body or query params
      const payload = {
        ...req.body,
        ...req.query,
        queue_name: queueName,
      };

      // Determine operation from route
      const operation = getOperationFromRoute(req.method, req.path);
      if (!operation) {
        return res.status(500).json({
          error: 'Could not determine operation for forwarding',
        });
      }

      logger.debug(
        {
          queueName,
          ownerNodeId,
          operation,
          method: req.method,
          path: req.path,
        },
        'Forwarding request to owner node'
      );

      // Forward via executeOrForward
      const response = await queueService.executeOrForward(
        queueName,
        operation,
        payload,
        async () => {
          // This should never be called since we already checked ownership
          throw new Error('Unexpected local execution in forwarding middleware');
        }
      );

      // Return forwarded response
      res.status(200).json(response);
    } catch (err) {
      logger.error(
        {
          error: err instanceof Error ? err.message : 'Unknown error',
          queueName,
          ownerNodeId,
        },
        'Request forwarding failed'
      );

      res.status(500).json({
        error: 'Request forwarding failed',
        message: err instanceof Error ? err.message : 'Unknown error',
      });
    }
  };
}

function getOperationFromRoute(method: string, path: string): string | null {
  // Map HTTP method + path to operation name
  if (method === 'POST' && path.includes('/messages')) {
    return 'sendMessage';
  }
  if (method === 'GET' && path.includes('/messages')) {
    return 'receiveMessage';
  }
  if (method === 'DELETE' && path.includes('/messages/')) {
    return 'deleteMessage';
  }
  if (method === 'PATCH' && path.includes('/visibility')) {
    return 'changeMessageVisibility';
  }
  if (method === 'GET' && path.includes('/attributes')) {
    return 'getQueueAttributes';
  }
  if (method === 'DELETE' && path.includes('/purge')) {
    return 'purgeQueue';
  }

  return null;
}

// Request ID middleware for distributed tracing

import { v4 as uuidv4 } from 'uuid';
import type { Request, Response, NextFunction } from 'express';
import type { IncomingMessage } from 'http';

declare global {
  namespace Express {
    interface Request {
      requestId?: string;
    }
  }
}

declare module 'http' {
  interface IncomingMessage {
    requestId?: string;
  }
}

export function requestIdMiddleware(req: Request, res: Response, next: NextFunction): void {
  // Use existing X-Request-ID if present, otherwise generate new UUID
  const requestId = (req.headers['x-request-id'] as string) || uuidv4();

  // Attach to request object for use in route handlers
  req.requestId = requestId;

  // Include in response headers for client-side correlation
  res.setHeader('X-Request-ID', requestId);

  next();
}

import type { IncomingMessage } from 'http';
import type { RequestHandler } from 'express';
import { SERVICE_AUTH_HEADER, verifyServiceRequest } from '@connorhoehn/service-runtime';

type Decision = { ok: true; serviceId?: string } | { ok: false; status: number; code: string };

/** Process-wide backend trust boundary; independent of optional queue ACLs. */
export class ServiceAuth {
  private readonly secret = process.env.MQ_SERVICE_AUTH_SECRET;
  private readonly allowedServices = (process.env.MQ_SERVICE_AUTH_ALLOWED_SERVICES ?? '')
    .split(',').map(value => value.trim()).filter(Boolean);
  /** Only an explicit `insecure` opens the no-secret shortcut; the host reads INSECURE_DEV_MODE once. */
  private readonly required: boolean;
  private readonly bodies = new WeakMap<IncomingMessage, string>();

  constructor(options: { insecure?: boolean } = {}) {
    this.required = !options.insecure;
  }

  get configured(): boolean { return Boolean(this.secret?.trim() && this.allowedServices.length); }
  get unavailable(): boolean {
    return !this.configured && (this.required || Boolean(this.secret?.trim()) || this.allowedServices.length > 0);
  }

  captureBody = (req: IncomingMessage, _res: unknown, body: Buffer): void => {
    this.bodies.set(req, body.toString('utf8'));
  };

  verify(req: IncomingMessage, target: string = req.url ?? '/'): Decision {
    if (this.unavailable) return { ok: false, status: 503, code: 'SERVICE_AUTH_NOT_CONFIGURED' };
    if (!this.configured) return { ok: true };
    const header = req.headers[SERVICE_AUTH_HEADER.toLowerCase()];
    if (typeof header !== 'string') return { ok: false, status: 401, code: 'SERVICE_AUTH_FAILED' };
    try {
      const result = verifyServiceRequest(header, { method: req.method ?? 'GET', target,
        body: this.bodies.get(req) ?? '' }, { secret: this.secret!, allowedServices: this.allowedServices, audience: 'message-queue' });
      return result.ok ? { ok: true, serviceId: result.serviceId } : { ok: false, status: 401, code: 'SERVICE_AUTH_FAILED' };
    } catch {
      return { ok: false, status: 401, code: 'SERVICE_AUTH_FAILED' };
    }
  }

  middleware: RequestHandler = (req, res, next) => {
    const result = this.verify(req, req.originalUrl);
    if (!result.ok) { res.status(result.status).json({ error: result.code }); return; }
    if (result.serviceId) res.locals.serviceId = result.serviceId;
    next();
  };
}

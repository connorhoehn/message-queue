import { createServiceRequestHeaders } from '@connorhoehn/service-runtime/signing';
import type {
  ChangeMessageVisibilityResponse, EnsureQueueResponse, MessageQueue, QueueConfiguration,
  QueueDefinition, QueueMessage, QueueSnapshot, ReceiveOptions, RequestOptions, SendOptions,
} from './types.cjs';
export type * from './types.cjs';

export interface HttpMessageQueueOptions {
  /** Bare HTTP origin. Paths, credentials, queries and fragments are rejected. */
  baseUrl: string;
  serviceId?: string;
  secret?: string;
  audience?: string;
  fetchImpl?: typeof fetch;
  /** Default 10000ms; long polls add their wait time to this budget. */
  timeoutMs?: number;
  requestHeaders?: (request: { url: string; method: string; body: string }) =>
    Record<string, string> | Promise<Record<string, string>>;
}

export class MessageQueueError extends Error {
  constructor(message: string, readonly status: number, readonly code = 'HttpError', readonly retryAfterMs?: number) {
    super(message);
    this.name = 'MessageQueueError';
  }
}

function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function deadline(value: number): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new RangeError('Queue request timeoutMs must be a positive timer-safe integer');
  }
  return value;
}

function retryAfter(value: string | null): number | undefined {
  if (!value) return undefined;
  if (/^\d+(\.\d+)?$/.test(value)) {
    const ms = Number(value) * 1000;
    return Number.isFinite(ms) ? ms : undefined;
  }
  const at = Date.parse(value);
  return Number.isFinite(at) ? Math.max(0, at - Date.now()) : undefined;
}

/** One CommonJS-compatible implementation shared by import and require consumers. */
export class HttpMessageQueue implements MessageQueue {
  readonly backend = 'http' as const;
  private readonly base: string;
  private readonly fetchImpl: typeof fetch;
  private readonly timeoutMs: number;
  private readonly sign?: ReturnType<typeof createServiceRequestHeaders>;

  constructor(private readonly options: HttpMessageQueueOptions) {
    const url = new URL(options.baseUrl);
    if (!['http:', 'https:'].includes(url.protocol) || url.pathname !== '/' || url.search || url.hash || url.username || url.password) {
      throw new TypeError('Queue baseUrl must be a bare HTTP origin without credentials');
    }
    this.base = url.origin;
    this.fetchImpl = options.fetchImpl ?? fetch;
    this.timeoutMs = deadline(options.timeoutMs ?? 10_000);
    if (options.secret !== undefined) {
      if (!options.serviceId) throw new TypeError('Queue signing requires serviceId');
      this.sign = createServiceRequestHeaders({ secret: options.secret,
        serviceId: options.serviceId, audience: options.audience ?? 'message-queue' });
    }
  }

  authHeaders(method: string, target: string, body: string): Record<string, string> {
    return this.sign?.({ url: this.base + target, method, body }) ?? {};
  }

  private async call(method: string, path: string, payload: unknown, options: RequestOptions = {}, allowed: number[] = []): Promise<{ status: number; body: Record<string, unknown> }> {
    const timeoutMs = deadline(options.timeoutMs ?? this.timeoutMs);
    const controller = new AbortController();
    const fail = (code: string): MessageQueueError => new MessageQueueError(`Queue request ${code}`, 0, code);
    const abort = (): void => controller.abort(fail('Aborted'));
    const timer = setTimeout(() => controller.abort(fail('Timeout')), timeoutMs);
    let rejectAbort: (() => void) | undefined;
    const aborted = new Promise<never>((_, reject) => {
      rejectAbort = () => reject(controller.signal.reason);
      controller.signal.addEventListener('abort', rejectAbort, { once: true });
    });
    options.signal?.addEventListener('abort', abort, { once: true });
    if (options.signal?.aborted) abort();
    try {
      return await Promise.race([aborted, (async () => {
        controller.signal.throwIfAborted();
        const target = path === '/ready' || path.startsWith('/api/') ? path : `/api/v1${path}`;
        const url = this.base + target;
        const body = payload === undefined ? '' : JSON.stringify(payload);
        const customHeaders = await this.options.requestHeaders?.({ url, method, body });
        controller.signal.throwIfAborted();
        const headers = new Headers(customHeaders);
        if (payload !== undefined) headers.set('content-type', 'application/json');
        for (const [name, value] of Object.entries(this.authHeaders(method, target, body))) headers.set(name, value);
        const response = await this.fetchImpl(url, { method, headers, signal: controller.signal,
          redirect: 'error', ...(payload === undefined ? {} : { body }) });
        const text = await response.text();
        let parsed: unknown;
        try { parsed = text ? JSON.parse(text) : {}; } catch { /* HTTP status still wins over a non-JSON error body. */ }
        if (!response.ok && !allowed.includes(response.status)) {
          const code = object(parsed) && typeof parsed.error_code === 'string' && /^[A-Za-z0-9_]{1,96}$/.test(parsed.error_code)
            ? parsed.error_code : response.status === 409 ? 'ConfigurationConflict' : 'HttpError';
          throw new MessageQueueError(`Queue ${method} request failed (${response.status}, ${code})`, response.status,
            code, retryAfter(response.headers.get('retry-after')));
        }
        if (!object(parsed)) throw new MessageQueueError('Queue returned an invalid JSON object', response.status, 'InvalidResponse');
        return { status: response.status, body: parsed };
      })()]);
    } catch (error) {
      if (error instanceof MessageQueueError) throw error;
      if (controller.signal.aborted) throw controller.signal.reason;
      // Never include fetch errors which can echo credentials or response content.
      throw fail('TransportError');
    } finally {
      clearTimeout(timer);
      options.signal?.removeEventListener('abort', abort);
      if (rejectAbort) controller.signal.removeEventListener('abort', rejectAbort);
    }
  }

  async ensure(queue: string, configuration: Partial<QueueConfiguration>, options: RequestOptions & { allowConflict?: boolean } = {}): Promise<EnsureQueueResponse> {
    const { body } = await this.call('PUT', `/queues/${encodeURIComponent(queue)}`, { configuration }, options, options.allowConflict ? [409] : []);
    if (!['created', 'noop', 'conflict'].includes(body.status as string)) throw new MessageQueueError('Queue ensure response is invalid', 200, 'InvalidResponse');
    if (body.status === 'conflict' && !options.allowConflict) throw new MessageQueueError('Queue configuration conflicts', 409, 'ConfigurationConflict');
    return body as unknown as EnsureQueueResponse;
  }

  async ensureQueue(def: QueueDefinition, options?: RequestOptions): Promise<void> {
    await this.ensure(def.name, { fifo_queue: def.fifo, visibility_timeout_seconds: def.visibilityTimeoutSeconds,
      ...(def.redrive ? { redrive_policy: { dead_letter_target_arn: `arn:message-queue:queue:${def.redrive.deadLetterQueue}`, max_receive_count: def.redrive.maxReceiveCount } } : {}) }, options);
  }

  async send(queue: string, body: string, options: SendOptions = {}): Promise<{ message_id: string }> {
    const { body: result } = await this.call('POST', `/queues/${encodeURIComponent(queue)}/messages`, {
      message_body: body, message_group_id: options.groupId, message_deduplication_id: options.deduplicationId,
      delay_seconds: options.delaySeconds, event_name: options.eventName, schema_version: options.schemaVersion,
    }, options);
    if (typeof result.message_id !== 'string' || !result.message_id) throw new MessageQueueError('Queue send response has no message id', 200, 'InvalidResponse');
    return { message_id: result.message_id };
  }

  async receive(queue: string, options: ReceiveOptions = {}): Promise<QueueMessage[]> {
    const { body } = await this.call('POST', `/queues/${encodeURIComponent(queue)}/messages/receive`, {
      max_number_of_messages: options.max ?? 1, visibility_timeout: options.visibilityTimeoutSeconds,
      wait_time_seconds: options.waitSeconds, consumer_group_id: options.consumerGroupId,
    }, { ...options, timeoutMs: options.timeoutMs ?? this.timeoutMs + (options.waitSeconds ?? 0) * 1000 });
    if (!Array.isArray(body.messages) || !body.messages.every((m: unknown) => object(m)
      && typeof m.message_id === 'string' && m.message_id.length > 0 && typeof m.receipt_handle === 'string' && m.receipt_handle.length > 0
      && typeof m.body === 'string' && Number.isSafeInteger(m.approximate_receive_count) && Number(m.approximate_receive_count) >= 1)) {
      throw new MessageQueueError('Queue receive response is invalid', 200, 'InvalidResponse');
    }
    return body.messages as QueueMessage[];
  }

  async ack(queue: string, receipt: string, options?: RequestOptions): Promise<boolean> {
    try {
      const { body } = await this.call('DELETE', `/queues/${encodeURIComponent(queue)}/messages/${encodeURIComponent(receipt)}`, undefined, options);
      if (typeof body.success !== 'boolean') throw new MessageQueueError('Queue acknowledgement response is invalid', 200, 'InvalidResponse');
      return body.success;
    } catch (error) {
      if (error instanceof MessageQueueError && error.code === 'InvalidReceiptHandle' && [400, 404].includes(error.status)) return false;
      throw error;
    }
  }

  async extend(queue: string, receipt: string, visibilityTimeoutSeconds: number, options?: RequestOptions): Promise<ChangeMessageVisibilityResponse> {
    try {
      const { body } = await this.call('PATCH', `/queues/${encodeURIComponent(queue)}/messages/${encodeURIComponent(receipt)}`,
        { visibility_timeout: visibilityTimeoutSeconds }, options);
      if (typeof body.success !== 'boolean' || (body.new_receipt_handle !== undefined && typeof body.new_receipt_handle !== 'string')) {
        throw new MessageQueueError('Queue visibility response is invalid', 200, 'InvalidResponse');
      }
      return body as unknown as ChangeMessageVisibilityResponse;
    } catch (error) {
      if (error instanceof MessageQueueError && error.code === 'InvalidReceiptHandle' && [400, 404].includes(error.status)) return { success: false };
      throw error;
    }
  }

  /** Dependency readiness, not merely process liveness; failure remains explicit. */
  async ready(options?: RequestOptions): Promise<void> {
    const { body } = await this.call('GET', '/ready', undefined, options);
    if (body.status !== 'ready') throw new MessageQueueError('Queue readiness response is invalid', 200, 'InvalidResponse');
  }

  /** Raw owner attributes for consumers needing more than the common snapshot. */
  async attributes(queue: string, options?: RequestOptions): Promise<Record<string, unknown> | null> {
    let result;
    try { result = await this.call('GET', `/queues/${encodeURIComponent(queue)}/attributes`, undefined, options); }
    catch (error) {
      if (error instanceof MessageQueueError && error.status === 404 && error.code === 'QueueDoesNotExist') return null;
      throw error;
    }
    const attrs = result.body.attributes;
    if (!object(attrs)) throw new MessageQueueError('Queue attributes response is invalid', 200, 'InvalidResponse');
    return attrs;
  }

  async inspect(queue: string, options?: RequestOptions): Promise<QueueSnapshot | null> {
    const attrs = await this.attributes(queue, options);
    if (!attrs) return null;
    const count = (key: string): number | null => {
      const raw = attrs[key];
      if (typeof raw !== 'number' && (typeof raw !== 'string' || !/^\d+$/.test(raw))) return null;
      const value = Number(raw);
      return Number.isSafeInteger(value) && value >= 0 ? value : null;
    };
    return { ready: count('ApproximateNumberOfMessages'), inFlight: count('ApproximateNumberOfMessagesNotVisible'),
      delayed: count('ApproximateNumberOfMessagesDelayed'), visibilityTimeoutSeconds: count('VisibilityTimeout'),
      fifo: attrs.FifoQueue === 'true' || attrs.FifoQueue === true ? true : attrs.FifoQueue === 'false' || attrs.FifoQueue === false ? false : null };
  }
}

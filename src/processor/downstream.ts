import type { WebhookEvent } from "../shared/types";

export interface DeliveryContext {
  correlationId: string;
  attempt: number;
}

/** The system the webhook is ultimately applied to (CRM, ERP, supplier API...). */
export interface Downstream {
  deliver(event: WebhookEvent, ctx: DeliveryContext): Promise<void>;
}

export class DownstreamError extends Error {
  override readonly name = "DownstreamError";
  constructor(
    message: string,
    readonly retryable: boolean,
    readonly status?: number,
  ) {
    super(message);
  }
}

export const isRetryableDownstreamError = (err: unknown): boolean =>
  // Unknown errors (network resets, DNS, timeouts) are treated as transient.
  err instanceof DownstreamError ? err.retryable : true;

/** 408/425/429 and 5xx are transient; every other 4xx means "this request will never work". */
export const isRetryableStatus = (status: number): boolean =>
  status === 408 || status === 425 || status === 429 || status >= 500;

export interface HttpDownstreamOptions {
  url: string;
  timeoutMs: number;
  fetchImpl?: typeof fetch;
}

/**
 * POSTs the event as JSON. The event id is sent as `Idempotency-Key` so a
 * downstream that supports it can deduplicate too (defence in depth: our own
 * idempotency record cannot cover "request sent, response lost").
 */
export class HttpDownstream implements Downstream {
  constructor(private readonly opts: HttpDownstreamOptions) {}

  async deliver(event: WebhookEvent, ctx: DeliveryContext): Promise<void> {
    const doFetch = this.opts.fetchImpl ?? fetch;
    const res = await doFetch(this.opts.url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "idempotency-key": event.id,
        "x-correlation-id": ctx.correlationId,
        "x-entity-version": String(event.version),
      },
      body: JSON.stringify(event),
      signal: AbortSignal.timeout(this.opts.timeoutMs),
    });
    if (res.ok) return;
    throw new DownstreamError(`downstream responded ${res.status}`, isRetryableStatus(res.status), res.status);
  }
}

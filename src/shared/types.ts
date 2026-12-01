/** Event delivered by the (hypothetical) webhook provider. */
export interface WebhookEvent {
  /** Provider-assigned unique event id. This is the idempotency key. */
  id: string;
  type: string;
  /** Entity the event refers to (order, booking, device...). Used for ordering. */
  entityId: string;
  /** Strictly increasing per entity. Used to drop stale (out-of-order) events. */
  version: number;
  occurredAt: string;
  data: unknown;
}

/** What the receiver puts on the queue. */
export interface QueueEnvelope {
  correlationId: string;
  receivedAt: string;
  event: WebhookEvent;
}

export class ValidationError extends Error {
  override readonly name = "ValidationError";
}

const isNonEmptyString = (v: unknown): v is string => typeof v === "string" && v.length > 0;

/** Hand-rolled validation keeps the Lambda bundle small and the rules explicit. */
export function parseWebhookEvent(raw: unknown): WebhookEvent {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
    throw new ValidationError("event must be a JSON object");
  }
  const o = raw as Record<string, unknown>;
  if (!isNonEmptyString(o.id)) throw new ValidationError("id must be a non-empty string");
  if (!isNonEmptyString(o.type)) throw new ValidationError("type must be a non-empty string");
  if (!isNonEmptyString(o.entityId)) throw new ValidationError("entityId must be a non-empty string");
  if (typeof o.version !== "number" || !Number.isSafeInteger(o.version) || o.version < 0) {
    throw new ValidationError("version must be a non-negative integer");
  }
  if (!isNonEmptyString(o.occurredAt) || Number.isNaN(Date.parse(o.occurredAt))) {
    throw new ValidationError("occurredAt must be an ISO-8601 timestamp");
  }
  return {
    id: o.id,
    type: o.type,
    entityId: o.entityId,
    version: o.version,
    occurredAt: o.occurredAt,
    data: o.data,
  };
}

export function parseEnvelope(body: string): QueueEnvelope {
  let json: unknown;
  try {
    json = JSON.parse(body);
  } catch {
    throw new ValidationError("queue message body is not valid JSON");
  }
  if (typeof json !== "object" || json === null) throw new ValidationError("envelope must be an object");
  const o = json as Record<string, unknown>;
  if (!isNonEmptyString(o.correlationId)) throw new ValidationError("envelope.correlationId missing");
  if (!isNonEmptyString(o.receivedAt)) throw new ValidationError("envelope.receivedAt missing");
  return { correlationId: o.correlationId, receivedAt: o.receivedAt, event: parseWebhookEvent(o.event) };
}

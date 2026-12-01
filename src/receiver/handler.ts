import type { APIGatewayProxyEventV2, APIGatewayProxyStructuredResultV2 } from "aws-lambda";
import { randomUUID } from "node:crypto";
import { errorFields, type Logger } from "../shared/logger";
import type { Metrics } from "../shared/metrics";
import { SIGNATURE_HEADER, verifySignature } from "../shared/signature";
import { parseWebhookEvent, ValidationError, type QueueEnvelope } from "../shared/types";

/** SQS allows 256 KiB per message; leave room for the envelope. */
export const MAX_BODY_BYTES = 200 * 1024;

export interface ReceiverDeps {
  /** Current signing secrets (more than one during rotation). */
  getSecrets: () => Promise<readonly string[]>;
  enqueue: (envelope: QueueEnvelope) => Promise<void>;
  logger: Logger;
  metrics: Metrics;
  now: () => number;
  toleranceSeconds?: number;
  newId?: () => string;
}

const json = (statusCode: number, body: Record<string, unknown>, correlationId: string): APIGatewayProxyStructuredResultV2 => ({
  statusCode,
  headers: { "content-type": "application/json", "x-correlation-id": correlationId },
  body: JSON.stringify(body),
});

/**
 * Receiver contract:
 *   401 bad/missing/expired signature (provider should NOT retry blindly)
 *   400 signed but not a valid event   413 too large
 *   202 accepted and durably enqueued  <- the provider's retry stops here
 *   500 could not enqueue (provider retries; the processor dedupes)
 * It does no business work, so it answers in a few milliseconds.
 */
export function createReceiver(deps: ReceiverDeps) {
  const newId = deps.newId ?? randomUUID;

  return async (event: APIGatewayProxyEventV2): Promise<APIGatewayProxyStructuredResultV2> => {
    const supplied = event.headers["x-correlation-id"];
    // Caller-supplied ids are only trusted if they look like ids (they end up in every log line).
    const correlationId =
      supplied !== undefined && /^[\w.-]{1,128}$/.test(supplied) ? supplied : (event.requestContext.requestId ?? newId());
    const log = deps.logger.child({ correlationId });

    const rawBody = decodeBody(event);
    if (Buffer.byteLength(rawBody, "utf8") > MAX_BODY_BYTES) {
      log.warn("payload too large");
      deps.metrics.put("PayloadRejected", 1);
      return json(413, { error: "payload_too_large" }, correlationId);
    }

    let secrets: readonly string[];
    try {
      secrets = await deps.getSecrets();
    } catch (err) {
      log.error("could not load signing secrets", errorFields(err));
      return json(500, { error: "internal_error" }, correlationId);
    }

    const verdict = verifySignature({
      header: event.headers[SIGNATURE_HEADER],
      rawBody,
      secrets,
      nowSeconds: Math.floor(deps.now() / 1000),
      ...(deps.toleranceSeconds !== undefined && { toleranceSeconds: deps.toleranceSeconds }),
    });
    if (!verdict.ok) {
      // Reason is logged, never returned: do not help an attacker tell a wrong
      // signature from a stale timestamp.
      log.warn("signature rejected", { reason: verdict.reason });
      deps.metrics.put("SignatureRejected", 1, "Count", { Reason: verdict.reason });
      return json(401, { error: "invalid_signature" }, correlationId);
    }

    let parsed;
    try {
      parsed = parseWebhookEvent(JSON.parse(rawBody));
    } catch (err) {
      const message = err instanceof ValidationError ? err.message : "body is not valid JSON";
      log.warn("invalid payload", { reason: message });
      deps.metrics.put("PayloadRejected", 1);
      return json(400, { error: "invalid_payload", detail: message }, correlationId);
    }

    try {
      await deps.enqueue({ correlationId, receivedAt: new Date(deps.now()).toISOString(), event: parsed });
    } catch (err) {
      log.error("enqueue failed", { eventId: parsed.id, ...errorFields(err) });
      deps.metrics.put("EnqueueFailure", 1);
      return json(500, { error: "enqueue_failed" }, correlationId);
    }

    log.info("webhook accepted", { eventId: parsed.id, entityId: parsed.entityId, version: parsed.version });
    deps.metrics.put("Accepted", 1);
    return json(202, { status: "accepted", eventId: parsed.id }, correlationId);
  };
}

function decodeBody(event: APIGatewayProxyEventV2): string {
  const body = event.body ?? "";
  return event.isBase64Encoded ? Buffer.from(body, "base64").toString("utf8") : body;
}

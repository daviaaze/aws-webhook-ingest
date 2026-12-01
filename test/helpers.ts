import type { SQSRecord } from "aws-lambda";
import { createLogger, type Logger } from "../src/shared/logger";
import { nullMetrics, type Metrics } from "../src/shared/metrics";
import type { QueueEnvelope, WebhookEvent } from "../src/shared/types";

export function makeEvent(overrides: Partial<WebhookEvent> = {}): WebhookEvent {
  return {
    id: "evt_1",
    type: "booking.updated",
    entityId: "booking_1",
    version: 1,
    occurredAt: "2026-01-01T00:00:00.000Z",
    data: { status: "confirmed" },
    ...overrides,
  };
}

export function makeEnvelope(overrides: Partial<WebhookEvent> = {}, correlationId = "corr-1"): QueueEnvelope {
  return { correlationId, receivedAt: "2026-01-01T00:00:01.000Z", event: makeEvent(overrides) };
}

export function sqsRecord(messageId: string, body: string, receiveCount = 1): SQSRecord {
  return {
    messageId,
    receiptHandle: `rh-${messageId}`,
    body,
    attributes: {
      ApproximateReceiveCount: String(receiveCount),
      SentTimestamp: "0",
      SenderId: "test",
      ApproximateFirstReceiveTimestamp: "0",
    },
    messageAttributes: {},
    md5OfBody: "",
    eventSource: "aws:sqs",
    eventSourceARN: "arn:aws:sqs:us-east-1:000000000000:q",
    awsRegion: "us-east-1",
  };
}

export const silentLogger: Logger = createLogger({}, { sink: () => undefined });

export interface CapturedLogs {
  logger: Logger;
  lines: Record<string, unknown>[];
}

export function capturingLogger(): CapturedLogs {
  const lines: Record<string, unknown>[] = [];
  return { logger: createLogger({}, { sink: (l) => lines.push(JSON.parse(l) as Record<string, unknown>) }), lines };
}

export interface CapturedMetrics {
  metrics: Metrics;
  points: { name: string; value: number; dimensions: Record<string, string> | undefined }[];
}

export function capturingMetrics(): CapturedMetrics {
  const points: CapturedMetrics["points"] = [];
  return { metrics: { put: (name, value, _unit, dimensions) => void points.push({ name, value, dimensions }) }, points };
}

export { nullMetrics };

import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { intFromEnv, requireEnv } from "../shared/env";
import { createLogger, levelFromEnv } from "../shared/logger";
import { createMetrics } from "../shared/metrics";
import { HttpDownstream } from "./downstream";
import { DynamoIdempotencyStore } from "./dynamo-store";
import { createProcessorHandler } from "./handler";

// Built once per cold start and reused across invocations.
const downstreamTimeoutMs = intFromEnv("DOWNSTREAM_TIMEOUT_MS", 5_000);

const store = new DynamoIdempotencyStore(DynamoDBDocumentClient.from(new DynamoDBClient({})), {
  tableName: requireEnv("TABLE_NAME"),
  leaseMs: intFromEnv("LEASE_SECONDS", 45) * 1000,
  retentionSeconds: intFromEnv("RETENTION_SECONDS", 7 * 24 * 3600),
});

export const handler = createProcessorHandler({
  store,
  guard: store,
  downstream: new HttpDownstream({ url: requireEnv("DOWNSTREAM_URL"), timeoutMs: downstreamTimeoutMs }),
  downstreamTimeoutMs,
  backoff: {
    maxAttempts: intFromEnv("DOWNSTREAM_MAX_ATTEMPTS", 4),
    baseMs: intFromEnv("BACKOFF_BASE_MS", 200),
    capMs: intFromEnv("BACKOFF_CAP_MS", 2_000),
  },
  logger: createLogger({ service: "processor" }, { level: levelFromEnv(process.env.LOG_LEVEL) }),
  metrics: createMetrics("processor"),
  now: Date.now,
});

import { SecretsManagerClient } from "@aws-sdk/client-secrets-manager";
import { SQSClient } from "@aws-sdk/client-sqs";
import { intFromEnv, requireEnv } from "../shared/env";
import { createLogger, levelFromEnv } from "../shared/logger";
import { createMetrics } from "../shared/metrics";
import { createReceiver } from "./handler";
import { createSecretsProvider } from "./secrets";
import { createSqsEnqueue } from "./sqs-enqueue";

export const handler = createReceiver({
  getSecrets: createSecretsProvider(new SecretsManagerClient({}), requireEnv("WEBHOOK_SECRET_ARN")),
  enqueue: createSqsEnqueue(new SQSClient({}), requireEnv("QUEUE_URL")),
  logger: createLogger({ service: "receiver" }, { level: levelFromEnv(process.env.LOG_LEVEL) }),
  metrics: createMetrics("receiver"),
  now: Date.now,
  toleranceSeconds: intFromEnv("SIGNATURE_TOLERANCE_SECONDS", 300),
});

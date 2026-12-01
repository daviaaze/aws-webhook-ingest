import * as aws from "@pulumi/aws";
import * as pulumi from "@pulumi/pulumi";
import * as path from "node:path";

/**
 * Stack: API Gateway HTTP API -> receiver Lambda -> SQS -> processor Lambda
 *        (+ DLQ, DynamoDB idempotency table, Secrets Manager secret, alarms).
 * Build the bundles first (`pnpm build`): code is read from ../dist/<function>.
 */
const config = new pulumi.Config();
const downstreamUrl = config.require("downstreamUrl");
const webhookSecret = config.requireSecret("webhookSecret");
const alarmEmail = config.get("alarmEmail");
const maxReceiveCount = config.getNumber("maxReceiveCount") ?? 5;
const processorMaxConcurrency = Math.max(2, config.getNumber("processorMaxConcurrency") ?? 5);

const prefix = `${pulumi.getProject()}-${pulumi.getStack()}`;
const distDir = (fn: string): string => path.join(__dirname, "..", "dist", fn);

// Timing contract (keep these consistent, see docs/decisions.md ADR-004):
//   processor timeout (30s) < idempotency lease (45s) < queue visibility timeout (180s = 6x timeout)
const PROCESSOR_TIMEOUT_S = 30;
const LEASE_SECONDS = 45;
const VISIBILITY_TIMEOUT_S = PROCESSOR_TIMEOUT_S * 6;
const DAY = 24 * 60 * 60;

// ---- queues ---------------------------------------------------------------------
const dlq = new aws.sqs.Queue("dlq", {
  name: `${prefix}-dlq`,
  // Longer than the source queue: the retention clock keeps running from the ORIGINAL enqueue time.
  messageRetentionSeconds: 14 * DAY,
  sqsManagedSseEnabled: true,
});

const queue = new aws.sqs.Queue("queue", {
  name: `${prefix}-events`,
  visibilityTimeoutSeconds: VISIBILITY_TIMEOUT_S,
  messageRetentionSeconds: 4 * DAY,
  sqsManagedSseEnabled: true,
  redrivePolicy: dlq.arn.apply((arn) => JSON.stringify({ deadLetterTargetArn: arn, maxReceiveCount })),
});

// Only this queue may dead-letter into the DLQ.
new aws.sqs.RedriveAllowPolicy("dlq-allow", {
  queueUrl: dlq.id,
  redriveAllowPolicy: queue.arn.apply((arn) => JSON.stringify({ redrivePermission: "byQueue", sourceQueueArns: [arn] })),
});

// ---- idempotency table ----------------------------------------------------------
const table = new aws.dynamodb.Table("idempotency", {
  name: `${prefix}-idempotency`,
  billingMode: "PAY_PER_REQUEST",
  hashKey: "pk",
  attributes: [{ name: "pk", type: "S" }],
  ttl: { attributeName: "expiresAt", enabled: true },
});

// ---- signing secret -------------------------------------------------------------
const secret = new aws.secretsmanager.Secret("webhook-secret", { name: `${prefix}/webhook-signing-secret` });
new aws.secretsmanager.SecretVersion("webhook-secret-v", { secretId: secret.id, secretString: webhookSecret });

// ---- IAM (one role per function, only what each one calls) -----------------------
const assumeLambda = aws.iam.assumeRolePolicyForPrincipal({ Service: "lambda.amazonaws.com" });

function logGroupFor(fnName: string): aws.cloudwatch.LogGroup {
  return new aws.cloudwatch.LogGroup(`${fnName}-logs`, { name: `/aws/lambda/${prefix}-${fnName}`, retentionInDays: 30 });
}
const receiverLogs = logGroupFor("receiver");
const processorLogs = logGroupFor("processor");

const receiverRole = new aws.iam.Role("receiver-role", { assumeRolePolicy: assumeLambda });
new aws.iam.RolePolicy("receiver-policy", {
  role: receiverRole.id,
  policy: pulumi
    .all([receiverLogs.arn, queue.arn, secret.arn])
    .apply(([logsArn, queueArn, secretArn]) =>
      JSON.stringify({
        Version: "2012-10-17",
        Statement: [
          { Effect: "Allow", Action: ["logs:CreateLogStream", "logs:PutLogEvents"], Resource: `${logsArn}:*` },
          { Effect: "Allow", Action: "sqs:SendMessage", Resource: queueArn },
          { Effect: "Allow", Action: "secretsmanager:GetSecretValue", Resource: secretArn },
        ],
      }),
    ),
});

const processorRole = new aws.iam.Role("processor-role", { assumeRolePolicy: assumeLambda });
new aws.iam.RolePolicy("processor-policy", {
  role: processorRole.id,
  policy: pulumi
    .all([processorLogs.arn, queue.arn, table.arn])
    .apply(([logsArn, queueArn, tableArn]) =>
      JSON.stringify({
        Version: "2012-10-17",
        Statement: [
          { Effect: "Allow", Action: ["logs:CreateLogStream", "logs:PutLogEvents"], Resource: `${logsArn}:*` },
          // What the SQS event source mapping needs to poll on the function's behalf.
          {
            Effect: "Allow",
            Action: ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"],
            Resource: queueArn,
          },
          {
            Effect: "Allow",
            Action: ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"],
            Resource: tableArn,
          },
        ],
      }),
    ),
});

// ---- functions ------------------------------------------------------------------
const receiver = new aws.lambda.Function(
  "receiver",
  {
    name: `${prefix}-receiver`,
    runtime: aws.lambda.Runtime.NodeJS22dX,
    architectures: ["arm64"],
    handler: "index.handler",
    code: new pulumi.asset.FileArchive(distDir("receiver")),
    role: receiverRole.arn,
    memorySize: 256,
    timeout: 10,
    loggingConfig: { logFormat: "Text", logGroup: receiverLogs.name },
    environment: {
      variables: {
        QUEUE_URL: queue.url,
        WEBHOOK_SECRET_ARN: secret.arn,
        SIGNATURE_TOLERANCE_SECONDS: "300",
      },
    },
  },
  { dependsOn: [receiverLogs] },
);

const processor = new aws.lambda.Function(
  "processor",
  {
    name: `${prefix}-processor`,
    runtime: aws.lambda.Runtime.NodeJS22dX,
    architectures: ["arm64"],
    handler: "index.handler",
    code: new pulumi.asset.FileArchive(distDir("processor")),
    role: processorRole.arn,
    memorySize: 256,
    timeout: PROCESSOR_TIMEOUT_S,
    loggingConfig: { logFormat: "Text", logGroup: processorLogs.name },
    environment: {
      variables: {
        TABLE_NAME: table.name,
        DOWNSTREAM_URL: downstreamUrl,
        LEASE_SECONDS: String(LEASE_SECONDS),
        DOWNSTREAM_TIMEOUT_MS: "5000",
        DOWNSTREAM_MAX_ATTEMPTS: "4",
      },
    },
  },
  { dependsOn: [processorLogs] },
);

new aws.lambda.EventSourceMapping("processor-from-queue", {
  eventSourceArn: queue.arn,
  functionName: processor.arn,
  batchSize: 10,
  maximumBatchingWindowInSeconds: 2,
  // Without this, one failing message makes the WHOLE batch visible again.
  functionResponseTypes: ["ReportBatchItemFailures"],
  scalingConfig: { maximumConcurrency: processorMaxConcurrency },
});

// ---- API ------------------------------------------------------------------------
const api = new aws.apigatewayv2.Api("api", { name: prefix, protocolType: "HTTP" });
const integration = new aws.apigatewayv2.Integration("receiver-integration", {
  apiId: api.id,
  integrationType: "AWS_PROXY",
  integrationUri: receiver.invokeArn,
  payloadFormatVersion: "2.0",
  timeoutMilliseconds: 5000,
});
new aws.apigatewayv2.Route("webhooks-route", {
  apiId: api.id,
  routeKey: "POST /webhooks",
  target: pulumi.interpolate`integrations/${integration.id}`,
});
new aws.apigatewayv2.Stage("default-stage", {
  apiId: api.id,
  name: "$default",
  autoDeploy: true,
  // Coarse flood protection in front of Lambda. Real per-provider limits belong in a WAF / usage plan.
  defaultRouteSettings: { throttlingBurstLimit: 100, throttlingRateLimit: 50 },
});
new aws.lambda.Permission("api-invokes-receiver", {
  action: "lambda:InvokeFunction",
  function: receiver.name,
  principal: "apigateway.amazonaws.com",
  sourceArn: pulumi.interpolate`${api.executionArn}/*/*`,
});

// ---- alarms ---------------------------------------------------------------------
const alarmTopic = new aws.sns.Topic("alarms", { name: `${prefix}-alarms` });
if (alarmEmail) {
  new aws.sns.TopicSubscription("alarm-email", { topic: alarmTopic.arn, protocol: "email", endpoint: alarmEmail });
}

function alarm(
  id: string,
  description: string,
  args: Pick<aws.cloudwatch.MetricAlarmArgs, "namespace" | "metricName" | "dimensions" | "statistic" | "period" | "threshold" | "comparisonOperator">,
): aws.cloudwatch.MetricAlarm {
  return new aws.cloudwatch.MetricAlarm(id, {
    alarmDescription: description,
    evaluationPeriods: 1,
    treatMissingData: "notBreaching",
    alarmActions: [alarmTopic.arn],
    okActions: [alarmTopic.arn],
    ...args,
  });
}

// Messages here exhausted all retries: a human (or the reconcile script) must act.
export const dlqDepthAlarm = alarm("dlq-depth", "Dead-letter queue is not empty", {
  namespace: "AWS/SQS",
  metricName: "ApproximateNumberOfMessagesVisible",
  dimensions: { QueueName: dlq.name },
  statistic: "Maximum",
  period: 60,
  threshold: 1,
  comparisonOperator: "GreaterThanOrEqualToThreshold",
});

// Function-level errors (crashes, timeouts, OOM). Per-message failures are reported via
// partial batch responses and do NOT count here: they surface as DLQ depth / queue age.
export const processorErrorsAlarm = alarm("processor-errors", "Processor Lambda is erroring", {
  namespace: "AWS/Lambda",
  metricName: "Errors",
  dimensions: { FunctionName: processor.name },
  statistic: "Sum",
  period: 300,
  threshold: 1,
  comparisonOperator: "GreaterThanOrEqualToThreshold",
});

export const queueAgeAlarm = alarm("queue-age", "Oldest message has been waiting for more than 15 minutes (consumer stuck or downstream retrying)", {
  namespace: "AWS/SQS",
  metricName: "ApproximateAgeOfOldestMessage",
  dimensions: { QueueName: queue.name },
  statistic: "Maximum",
  period: 300,
  threshold: 900,
  comparisonOperator: "GreaterThanThreshold",
});

export const receiverErrorsAlarm = alarm("receiver-errors", "Receiver Lambda is erroring (webhooks may be rejected)", {
  namespace: "AWS/Lambda",
  metricName: "Errors",
  dimensions: { FunctionName: receiver.name },
  statistic: "Sum",
  period: 300,
  threshold: 1,
  comparisonOperator: "GreaterThanOrEqualToThreshold",
});

// ---- outputs --------------------------------------------------------------------
export const webhookUrl = pulumi.interpolate`${api.apiEndpoint}/webhooks`;
export const queueUrl = queue.url;
export const dlqUrl = dlq.url;
export const tableName = table.name;

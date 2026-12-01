/* eslint-disable @typescript-eslint/no-unsafe-member-access, @typescript-eslint/no-unsafe-assignment, @typescript-eslint/no-unsafe-return, @typescript-eslint/no-unsafe-argument, @typescript-eslint/no-explicit-any --
   resource inputs captured from the Pulumi mock engine are untyped by nature */
/**
 * Offline checks of the Pulumi program using Pulumi's mock engine: nothing is
 * deployed and no AWS credentials are needed. They pin the properties that, if
 * wrong, break the reliability story silently (DLQ wiring, partial batch
 * failures, timeouts, least-privilege IAM).
 */
import * as pulumi from "@pulumi/pulumi";
import { beforeAll, describe, expect, it } from "vitest";

interface Recorded {
  type: string;
  name: string;
  inputs: Record<string, any>;
}
const resources: Recorded[] = [];
const ofType = (type: string): Recorded[] => resources.filter((r) => r.type === type);
const one = (type: string, name?: string): Recorded => {
  const found = ofType(type).filter((r) => name === undefined || r.name === name);
  if (found.length !== 1) throw new Error(`expected exactly one ${type} ${name ?? ""}, got ${found.length}`);
  return found[0] as Recorded;
};

const PROJECT = "aws-webhook-ingest";

async function waitFor(predicate: () => boolean, timeoutMs = 10_000): Promise<void> {
  const start = Date.now();
  while (!predicate()) {
    if (Date.now() - start > timeoutMs) throw new Error("timed out waiting for Pulumi resources to register");
    await new Promise((r) => setTimeout(r, 25));
  }
}

beforeAll(async () => {
  await pulumi.runtime.setMocks(
    {
      newResource: (args) => {
        resources.push({ type: args.type, name: args.name, inputs: args.inputs as Recorded["inputs"] });
        const name = (args.inputs.name as string | undefined) ?? args.name;
        return {
          id: `${args.name}-id`,
          state: {
            ...args.inputs,
            name,
            arn: `arn:aws:mock:us-east-1:000000000000:${args.type.split(":")[0]}:${name}`,
            url: `https://sqs.mock/${name}`,
            invokeArn: `arn:aws:mock:invoke:${name}`,
            apiEndpoint: "https://api.mock",
            executionArn: `arn:aws:execute-api:us-east-1:000000000000:${args.name}`,
          },
        };
      },
      call: (args) => args.inputs,
    },
    PROJECT,
    "test",
    false,
  );
  pulumi.runtime.setAllConfig(
    {
      [`${PROJECT}:downstreamUrl`]: "https://downstream.example/events",
      [`${PROJECT}:webhookSecret`]: "unit-test-secret",
    },
    [`${PROJECT}:webhookSecret`],
  );
  await import("../index");
  await waitFor(
    () =>
      ofType("aws:iam/rolePolicy:RolePolicy").length === 2 &&
      ofType("aws:lambda/eventSourceMapping:EventSourceMapping").length === 1 &&
      ofType("aws:cloudwatch/metricAlarm:MetricAlarm").length === 4 &&
      ofType("aws:sqs/redriveAllowPolicy:RedriveAllowPolicy").length === 1,
  );
});

describe("queues", () => {
  it("dead-letters after maxReceiveCount to the DLQ", () => {
    const policy = JSON.parse(one("aws:sqs/queue:Queue", "queue").inputs.redrivePolicy as string) as {
      deadLetterTargetArn: string;
      maxReceiveCount: number;
    };
    expect(policy.maxReceiveCount).toBe(5);
    expect(policy.deadLetterTargetArn).toContain("dlq");
  });

  it("keeps DLQ messages longer than the source queue and restricts who may dead-letter into it", () => {
    const main = one("aws:sqs/queue:Queue", "queue").inputs;
    const dlq = one("aws:sqs/queue:Queue", "dlq").inputs;
    expect(dlq.messageRetentionSeconds).toBeGreaterThan(main.messageRetentionSeconds as number);
    const allow = JSON.parse(one("aws:sqs/redriveAllowPolicy:RedriveAllowPolicy").inputs.redriveAllowPolicy as string) as {
      redrivePermission: string;
    };
    expect(allow.redrivePermission).toBe("byQueue");
  });

  it("encrypts both queues at rest", () => {
    for (const q of ofType("aws:sqs/queue:Queue")) expect(q.inputs.sqsManagedSseEnabled).toBe(true);
  });
});

describe("processor wiring", () => {
  const esm = () => one("aws:lambda/eventSourceMapping:EventSourceMapping").inputs;
  const processor = () => one("aws:lambda/function:Function", "processor").inputs;

  it("reports partial batch failures", () => {
    expect(esm().functionResponseTypes).toContain("ReportBatchItemFailures");
  });

  it("caps concurrency to protect the downstream (SQS minimum is 2)", () => {
    expect(esm().scalingConfig.maximumConcurrency).toBeGreaterThanOrEqual(2);
  });

  it("respects timeout < lease < visibility timeout (>= 6x function timeout)", () => {
    const timeout = processor().timeout as number;
    const lease = Number(processor().environment.variables.LEASE_SECONDS);
    const visibility = one("aws:sqs/queue:Queue", "queue").inputs.visibilityTimeoutSeconds as number;
    expect(lease).toBeGreaterThan(timeout);
    expect(visibility).toBeGreaterThanOrEqual(6 * timeout);
    expect(visibility).toBeGreaterThan(lease);
  });

  it("uses Node 22 on arm64 for both functions", () => {
    for (const fn of ofType("aws:lambda/function:Function")) {
      expect(fn.inputs.runtime).toBe("nodejs22.x");
      expect(fn.inputs.architectures).toEqual(["arm64"]);
    }
  });

  it("provides every environment variable the handlers require", () => {
    expect(Object.keys(processor().environment.variables)).toEqual(
      expect.arrayContaining(["TABLE_NAME", "DOWNSTREAM_URL"]),
    );
    expect(Object.keys(one("aws:lambda/function:Function", "receiver").inputs.environment.variables)).toEqual(
      expect.arrayContaining(["QUEUE_URL", "WEBHOOK_SECRET_ARN"]),
    );
  });
});

describe("idempotency table", () => {
  it("uses on-demand billing and the TTL attribute the code writes (expiresAt)", () => {
    const t = one("aws:dynamodb/table:Table").inputs;
    expect(t.billingMode).toBe("PAY_PER_REQUEST");
    expect(t.hashKey).toBe("pk");
    expect(t.ttl).toEqual({ attributeName: "expiresAt", enabled: true });
  });
});

describe("least-privilege IAM", () => {
  type Statement = { Effect: string; Action: string | string[]; Resource: string | string[] };
  const statements = (roleName: string): Statement[] => {
    const policy = ofType("aws:iam/rolePolicy:RolePolicy").find((p) => p.name === roleName);
    return (JSON.parse(policy?.inputs.policy as string) as { Statement: Statement[] }).Statement;
  };
  const actions = (s: Statement[]): string[] => s.flatMap((x) => (Array.isArray(x.Action) ? x.Action : [x.Action]));

  it.each(["receiver-policy", "processor-policy"])("%s has no wildcard actions or resources", (name) => {
    for (const s of statements(name)) {
      expect(s.Effect).toBe("Allow");
      for (const a of Array.isArray(s.Action) ? s.Action : [s.Action]) expect(a).not.toContain("*");
      for (const r of Array.isArray(s.Resource) ? s.Resource : [s.Resource]) expect(r).not.toBe("*");
    }
  });

  it("receiver can only send to the queue and read its secret", () => {
    expect(actions(statements("receiver-policy")).sort()).toEqual(
      ["logs:CreateLogStream", "logs:PutLogEvents", "secretsmanager:GetSecretValue", "sqs:SendMessage"].sort(),
    );
  });

  it("processor can poll the queue and use the table, but cannot send, read secrets or scan", () => {
    const a = actions(statements("processor-policy"));
    expect(a).toEqual(expect.arrayContaining(["sqs:ReceiveMessage", "sqs:DeleteMessage", "dynamodb:PutItem"]));
    expect(a).not.toContain("sqs:SendMessage");
    expect(a.some((x) => x.startsWith("secretsmanager:"))).toBe(false);
    expect(a).not.toContain("dynamodb:Scan");
  });
});

describe("alarms", () => {
  const alarm = (name: string) => one("aws:cloudwatch/metricAlarm:MetricAlarm", name).inputs;

  it("alerts as soon as one message is in the DLQ", () => {
    const a = alarm("dlq-depth");
    expect(a.metricName).toBe("ApproximateNumberOfMessagesVisible");
    expect(a.threshold).toBe(1);
    expect(a.comparisonOperator).toBe("GreaterThanOrEqualToThreshold");
  });

  it("alerts on processor function errors", () => {
    const a = alarm("processor-errors");
    expect(a.namespace).toBe("AWS/Lambda");
    expect(a.metricName).toBe("Errors");
  });

  it("notifies an SNS topic and treats missing data as healthy", () => {
    for (const a of ofType("aws:cloudwatch/metricAlarm:MetricAlarm")) {
      expect(a.inputs.alarmActions).toHaveLength(1);
      expect(a.inputs.treatMissingData).toBe("notBreaching");
    }
  });
});

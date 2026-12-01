import { GetSecretValueCommand, SecretsManagerClient } from "@aws-sdk/client-secrets-manager";
import { SendMessageCommand, SQSClient } from "@aws-sdk/client-sqs";
import type { APIGatewayProxyEventV2 } from "aws-lambda";
import { mockClient } from "aws-sdk-client-mock";
import { describe, expect, it } from "vitest";
import { createReceiver, MAX_BODY_BYTES } from "../src/receiver/handler";
import { createSecretsProvider } from "../src/receiver/secrets";
import { createSqsEnqueue } from "../src/receiver/sqs-enqueue";
import { buildSignatureHeader } from "../src/shared/signature";
import type { QueueEnvelope } from "../src/shared/types";
import { capturingLogger, capturingMetrics, makeEvent } from "./helpers";

const SECRET = "whsec_unit";
const NOW_MS = 1_800_000_000_000;
const NOW_S = NOW_MS / 1000;

function setup(opts: { enqueueError?: Error; secretsError?: Error } = {}) {
  const enqueued: QueueEnvelope[] = [];
  const logs = capturingLogger();
  const m = capturingMetrics();
  const handler = createReceiver({
    getSecrets: () => (opts.secretsError ? Promise.reject(opts.secretsError) : Promise.resolve([SECRET])),
    enqueue: (e) => (opts.enqueueError ? Promise.reject(opts.enqueueError) : (enqueued.push(e), Promise.resolve())),
    logger: logs.logger,
    metrics: m.metrics,
    now: () => NOW_MS,
    newId: () => "generated-id",
  });
  return { handler, enqueued, logs, m };
}

function request(body: string, headers: Record<string, string> = {}, base64 = false): APIGatewayProxyEventV2 {
  return {
    version: "2.0",
    routeKey: "POST /webhooks",
    rawPath: "/webhooks",
    rawQueryString: "",
    headers,
    isBase64Encoded: base64,
    body: base64 ? Buffer.from(body).toString("base64") : body,
    requestContext: { requestId: "apigw-req-1" },
  } as unknown as APIGatewayProxyEventV2;
}

const signed = (body: string, extra: Record<string, string> = {}, ts = NOW_S) =>
  request(body, { "x-signature": buildSignatureHeader(SECRET, ts, body), ...extra });

describe("receiver", () => {
  const body = JSON.stringify(makeEvent());

  it("returns 202 and enqueues a correctly signed event", async () => {
    const { handler, enqueued, m } = setup();
    const res = await handler(signed(body));
    expect(res.statusCode).toBe(202);
    expect(JSON.parse(res.body as string)).toEqual({ status: "accepted", eventId: "evt_1" });
    expect(enqueued).toHaveLength(1);
    expect(enqueued[0]).toMatchObject({ correlationId: "apigw-req-1", event: { id: "evt_1", version: 1 } });
    expect(m.points.map((p) => p.name)).toEqual(["Accepted"]);
  });

  it("accepts base64-encoded bodies (API Gateway may encode)", async () => {
    const { handler, enqueued } = setup();
    const res = await handler({ ...signed(body), body: Buffer.from(body).toString("base64"), isBase64Encoded: true });
    expect(res.statusCode).toBe(202);
    expect(enqueued).toHaveLength(1);
  });

  it("does not enqueue and returns 401 for a bad signature", async () => {
    const { handler, enqueued, m, logs } = setup();
    const res = await handler(request(body, { "x-signature": `t=${NOW_S},v1=${"0".repeat(64)}` }));
    expect(res.statusCode).toBe(401);
    expect(enqueued).toHaveLength(0);
    // The reason is logged / measured but never leaked to the caller.
    expect(res.body).not.toContain("mismatch");
    expect(logs.lines.find((l) => l.message === "signature rejected")).toMatchObject({ reason: "signature_mismatch" });
    expect(m.points[0]).toMatchObject({ name: "SignatureRejected", dimensions: { Reason: "signature_mismatch" } });
  });

  it("returns 401 when the header is missing or the timestamp is a replay", async () => {
    const { handler, enqueued } = setup();
    expect((await handler(request(body))).statusCode).toBe(401);
    expect((await handler(signed(body, {}, NOW_S - 3600))).statusCode).toBe(401);
    expect(enqueued).toHaveLength(0);
  });

  it("returns 400 for a validly signed body that is not a valid event", async () => {
    const { handler, enqueued } = setup();
    const notJson = await handler(signed("{oops"));
    expect(notJson.statusCode).toBe(400);
    const noId = await handler(signed(JSON.stringify({ ...makeEvent(), id: "" })));
    expect(noId.statusCode).toBe(400);
    expect(enqueued).toHaveLength(0);
  });

  it("returns 413 for oversized payloads before doing any crypto", async () => {
    const { handler, enqueued } = setup();
    const res = await handler(request("x".repeat(MAX_BODY_BYTES + 1)));
    expect(res.statusCode).toBe(413);
    expect(enqueued).toHaveLength(0);
  });

  it("returns 500 (so the provider retries) when the queue is unavailable", async () => {
    const { handler, m } = setup({ enqueueError: new Error("sqs down") });
    const res = await handler(signed(body));
    expect(res.statusCode).toBe(500);
    expect(m.points.map((p) => p.name)).toContain("EnqueueFailure");
  });

  it("returns 500 when secrets cannot be loaded, without leaking details", async () => {
    const { handler } = setup({ secretsError: new Error("AccessDenied arn:aws:...") });
    const res = await handler(signed(body));
    expect(res.statusCode).toBe(500);
    expect(res.body).not.toContain("AccessDenied");
  });

  it("propagates a well-formed caller correlation id and replaces a suspicious one", async () => {
    const { handler, enqueued } = setup();
    const ok = await handler(signed(body, { "x-correlation-id": "trace-123.abc" }));
    expect(ok.headers?.["x-correlation-id"]).toBe("trace-123.abc");
    const bad = await handler(signed(body, { "x-correlation-id": "a b\nc{}" }));
    expect(bad.headers?.["x-correlation-id"]).toBe("apigw-req-1");
    expect(enqueued.map((e) => e.correlationId)).toEqual(["trace-123.abc", "apigw-req-1"]);
  });
});

describe("createSqsEnqueue", () => {
  it("sends the envelope as JSON with the correlation id as a message attribute", async () => {
    const sqs = mockClient(SQSClient);
    sqs.on(SendMessageCommand).resolves({});
    const envelope: QueueEnvelope = { correlationId: "c1", receivedAt: "2026-01-01T00:00:00Z", event: makeEvent() };
    await createSqsEnqueue(new SQSClient({}), "https://sqs/q")(envelope);
    const input = sqs.commandCalls(SendMessageCommand)[0]?.args[0].input;
    expect(input?.QueueUrl).toBe("https://sqs/q");
    expect(JSON.parse(input?.MessageBody as string)).toEqual(envelope);
    expect(input?.MessageAttributes?.correlationId?.StringValue).toBe("c1");
    sqs.restore();
  });
});

describe("createSecretsProvider", () => {
  it("splits multi-line secrets (rotation) and caches within the TTL", async () => {
    const sm = mockClient(SecretsManagerClient);
    sm.on(GetSecretValueCommand).resolves({ SecretString: "new\nold\n\n" });
    let t = 0;
    const get = createSecretsProvider(new SecretsManagerClient({}), "arn", { ttlMs: 1000, now: () => t });
    expect(await get()).toEqual(["new", "old"]);
    t = 999;
    await get();
    expect(sm.commandCalls(GetSecretValueCommand)).toHaveLength(1);
    t = 1000;
    await get();
    expect(sm.commandCalls(GetSecretValueCommand)).toHaveLength(2);
    sm.restore();
  });

  it("fails loudly on an empty secret", async () => {
    const sm = mockClient(SecretsManagerClient);
    sm.on(GetSecretValueCommand).resolves({ SecretString: "  \n" });
    await expect(createSecretsProvider(new SecretsManagerClient({}), "arn")()).rejects.toThrow("empty");
    sm.restore();
  });
});

import type { SQSEvent } from "aws-lambda";
import { describe, expect, it } from "vitest";
import { toBatchResponse } from "../src/processor/batch";
import { DownstreamError, type Downstream } from "../src/processor/downstream";
import { createProcessorHandler } from "../src/processor/handler";
import { InMemoryIdempotencyStore } from "../src/processor/memory-store";
import type { WebhookEvent } from "../src/shared/types";
import { capturingLogger, capturingMetrics, makeEnvelope, sqsRecord } from "./helpers";

describe("toBatchResponse", () => {
  const records = [{ messageId: "a" }, { messageId: "b" }, { messageId: "c" }];
  const ok = { status: "fulfilled", value: undefined } as const;
  const ko = { status: "rejected", reason: new Error("x") } as const;

  it("returns an empty failure list when everything succeeded", () => {
    expect(toBatchResponse(records, [ok, ok, ok])).toEqual({ batchItemFailures: [] });
  });
  it("lists only the failed message ids, preserving the mapping by position", () => {
    expect(toBatchResponse(records, [ok, ko, ok])).toEqual({ batchItemFailures: [{ itemIdentifier: "b" }] });
    expect(toBatchResponse(records, [ko, ok, ko])).toEqual({
      batchItemFailures: [{ itemIdentifier: "a" }, { itemIdentifier: "c" }],
    });
  });
  it("fails everything if all rejected", () => {
    expect(toBatchResponse(records, [ko, ko, ko]).batchItemFailures).toHaveLength(3);
  });
});

describe("processor handler (partial batch failure)", () => {
  function setup(failFor: (event: WebhookEvent) => Error | undefined) {
    const store = new InMemoryIdempotencyStore({ leaseMs: 45_000, retentionMs: 86_400_000 });
    const delivered: string[] = [];
    const downstream: Downstream = {
      deliver(event) {
        const err = failFor(event);
        if (err) return Promise.reject(err);
        delivered.push(event.id);
        return Promise.resolve();
      },
    };
    const logs = capturingLogger();
    const m = capturingMetrics();
    const handler = createProcessorHandler({
      store,
      guard: store,
      downstream,
      downstreamTimeoutMs: 1_000,
      backoff: { maxAttempts: 2, baseMs: 1, capMs: 1 },
      logger: logs.logger,
      metrics: m.metrics,
      now: () => 1_000_000,
      sleep: () => Promise.resolve(),
    });
    const context = { getRemainingTimeInMillis: () => 30_000 };
    return { handler, context, delivered, logs, m };
  }

  const body = (id: string, entityId = id) => JSON.stringify(makeEnvelope({ id, entityId }));

  it("reports only failing records; healthy ones in the same batch are not retried", async () => {
    const { handler, context, delivered } = setup((e) =>
      e.id === "bad" ? new DownstreamError("500", true, 500) : undefined,
    );
    const event: SQSEvent = {
      Records: [sqsRecord("m1", body("ok1")), sqsRecord("m2", body("bad")), sqsRecord("m3", body("ok2"))],
    };
    const res = await handler(event, context);
    expect(res).toEqual({ batchItemFailures: [{ itemIdentifier: "m2" }] });
    expect(delivered.sort()).toEqual(["ok1", "ok2"]);
  });

  it("applies same-entity events of one batch in version order, even if delivered reordered", async () => {
    const { handler, context, delivered } = setup(() => undefined);
    const rec = (m: string, id: string, version: number) =>
      sqsRecord(m, JSON.stringify(makeEnvelope({ id, entityId: "shared", version })));
    const res = await handler({ Records: [rec("m1", "v3", 3), rec("m2", "v1", 1), rec("m3", "v2", 2)] }, context);
    expect(delivered).toEqual(["v1", "v2", "v3"]);
    expect(res.batchItemFailures).toEqual([]);
  });

  it("returns an empty list when all succeed", async () => {
    const { handler, context } = setup(() => undefined);
    const res = await handler({ Records: [sqsRecord("m1", body("a")), sqsRecord("m2", body("b"))] }, context);
    expect(res.batchItemFailures).toEqual([]);
  });

  it("treats a malformed message as an item failure (-> DLQ) without failing the batch", async () => {
    const { handler, context, delivered } = setup(() => undefined);
    const res = await handler(
      { Records: [sqsRecord("m1", "not json"), sqsRecord("m2", body("good")), sqsRecord("m3", '{"correlationId":"c"}')] },
      context,
    );
    expect(res.batchItemFailures.map((f) => f.itemIdentifier)).toEqual(["m1", "m3"]);
    expect(delivered).toEqual(["good"]);
  });

  it("a duplicate inside the same batch is delivered once and both messages are acknowledged", async () => {
    const { handler, context, delivered } = setup(() => undefined);
    const res = await handler({ Records: [sqsRecord("m1", body("dup")), sqsRecord("m2", body("dup"))] }, context);
    // Same entity => processed sequentially, so the second copy sees COMPLETED, not IN_PROGRESS.
    expect(delivered).toEqual(["dup"]);
    expect(res.batchItemFailures).toEqual([]);
  });

  it("logs failures with correlation id, message id and receive count; emits a failure metric", async () => {
    const { handler, context, logs, m } = setup(() => new DownstreamError("500", true, 500));
    await handler({ Records: [sqsRecord("m9", JSON.stringify(makeEnvelope({ id: "e9" }, "corr-9")), 3)] }, context);
    const failure = logs.lines.find((l) => l.message === "record failed; reporting as batch item failure");
    expect(failure).toMatchObject({ messageId: "m9", errorName: "DownstreamError" });
    const warn = logs.lines.find((l) => l.message === "event is in progress elsewhere; will retry via SQS");
    expect(warn).toBeUndefined();
    const retryLog = logs.lines.find((l) => l.message === "downstream call failed; backing off");
    expect(retryLog).toMatchObject({ correlationId: "corr-9", messageId: "m9", receiveCount: "3", eventId: "e9" });
    expect(m.points.map((p) => p.name)).toContain("RecordFailed");
  });
});

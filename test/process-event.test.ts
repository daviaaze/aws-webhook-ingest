import { beforeEach, describe, expect, it } from "vitest";
import { DownstreamError, type Downstream } from "../src/processor/downstream";
import { InProgressError } from "../src/processor/idempotency";
import { InMemoryIdempotencyStore } from "../src/processor/memory-store";
import { processEvent, type ProcessDeps } from "../src/processor/process-event";
import type { WebhookEvent } from "../src/shared/types";
import { capturingMetrics, makeEnvelope, silentLogger } from "./helpers";

class FakeDownstream implements Downstream {
  delivered: { id: string; version: number; attempt: number }[] = [];
  calls = 0;
  /** Return an error to throw for this call, or undefined to succeed. */
  behaviour: (call: number, event: WebhookEvent) => Error | undefined = () => undefined;

  deliver(event: WebhookEvent, ctx: { attempt: number }): Promise<void> {
    const err = this.behaviour(++this.calls, event);
    if (err) return Promise.reject(err);
    this.delivered.push({ id: event.id, version: event.version, attempt: ctx.attempt });
    return Promise.resolve();
  }
}

describe("processEvent", () => {
  let store: InMemoryIdempotencyStore;
  let downstream: FakeDownstream;
  let clock: number;
  let metricsCapture: ReturnType<typeof capturingMetrics>;
  let deps: ProcessDeps;
  const sleeps: number[] = [];

  beforeEach(() => {
    clock = 1_000_000;
    sleeps.length = 0;
    store = new InMemoryIdempotencyStore({ leaseMs: 45_000, retentionMs: 86_400_000 });
    downstream = new FakeDownstream();
    metricsCapture = capturingMetrics();
    deps = {
      store,
      guard: store,
      downstream,
      backoff: { maxAttempts: 3, baseMs: 100, capMs: 1_000 },
      logger: silentLogger,
      metrics: metricsCapture.metrics,
      now: () => clock,
      sleep: (ms) => (sleeps.push(ms), Promise.resolve()),
      rng: () => 0.5,
    };
  });

  const metricNames = () => metricsCapture.points.map((p) => p.name);

  it("delivers a new event once and marks it completed", async () => {
    await expect(processEvent(deps, makeEnvelope())).resolves.toBe("processed");
    expect(downstream.delivered).toHaveLength(1);
    expect(store.statusOf("evt_1")).toBe("COMPLETED");
    expect(metricNames()).toEqual(["Processed"]);
  });

  it("skips a duplicate delivery of the same event id", async () => {
    await processEvent(deps, makeEnvelope());
    await expect(processEvent(deps, makeEnvelope())).resolves.toBe("duplicate");
    await expect(processEvent(deps, makeEnvelope())).resolves.toBe("duplicate");
    expect(downstream.delivered).toHaveLength(1);
    expect(metricNames().filter((m) => m === "DuplicateSkipped")).toHaveLength(2);
  });

  it("of two concurrent copies only one reaches the downstream; the other is retried later", async () => {
    const results = await Promise.allSettled([processEvent(deps, makeEnvelope()), processEvent(deps, makeEnvelope())]);
    expect(results.map((r) => r.status).sort()).toEqual(["fulfilled", "rejected"]);
    const rejected = results.find((r) => r.status === "rejected");
    expect((rejected as PromiseRejectedResult).reason).toBeInstanceOf(InProgressError);
    expect(downstream.delivered).toHaveLength(1);

    // SQS redelivers the loser: it is now a harmless duplicate.
    await expect(processEvent(deps, makeEnvelope())).resolves.toBe("duplicate");
  });

  it("retries transient downstream failures with backoff inside one invocation", async () => {
    downstream.behaviour = (call) => (call < 3 ? new DownstreamError("503", true, 503) : undefined);
    await expect(processEvent(deps, makeEnvelope())).resolves.toBe("processed");
    expect(downstream.calls).toBe(3);
    expect(downstream.delivered[0]?.attempt).toBe(3);
    expect(sleeps).toEqual([50, 100]);
    expect(metricNames().filter((m) => m === "DownstreamRetry")).toHaveLength(2);
  });

  it("when retries are exhausted it releases the lease, rethrows and does not advance the version", async () => {
    downstream.behaviour = () => new DownstreamError("503", true, 503);
    await expect(processEvent(deps, makeEnvelope({ version: 4 }))).rejects.toThrow("503");
    expect(downstream.calls).toBe(3);
    expect(store.statusOf("evt_1")).toBeUndefined();
    expect(await store.highWaterMark("booking_1")).toBeUndefined();

    // The SQS redelivery starts from scratch and succeeds once the downstream recovers.
    downstream.behaviour = () => undefined;
    await expect(processEvent(deps, makeEnvelope({ version: 4 }))).resolves.toBe("processed");
    expect(await store.highWaterMark("booking_1")).toBe(4);
  });

  it("does not retry permanent (4xx) failures in-process", async () => {
    downstream.behaviour = () => new DownstreamError("422", false, 422);
    await expect(processEvent(deps, makeEnvelope())).rejects.toThrow("422");
    expect(downstream.calls).toBe(1);
    expect(sleeps).toEqual([]);
    expect(store.statusOf("evt_1")).toBeUndefined();
  });

  it("drops an out-of-order (older) event after a newer one was applied", async () => {
    await processEvent(deps, makeEnvelope({ id: "evt_v3", version: 3 }));
    await expect(processEvent(deps, makeEnvelope({ id: "evt_v2", version: 2 }))).resolves.toBe("stale");
    expect(downstream.delivered.map((d) => d.id)).toEqual(["evt_v3"]);
    expect(store.statusOf("evt_v2")).toBe("COMPLETED"); // duplicates of the stale event are cheap too
    expect(metricNames()).toContain("StaleSkipped");
  });

  it("applies in-order events and tracks versions per entity", async () => {
    await processEvent(deps, makeEnvelope({ id: "a1", entityId: "A", version: 1 }));
    await processEvent(deps, makeEnvelope({ id: "b1", entityId: "B", version: 1 }));
    await processEvent(deps, makeEnvelope({ id: "a2", entityId: "A", version: 2 }));
    expect(downstream.delivered.map((d) => d.id)).toEqual(["a1", "b1", "a2"]);
  });

  it("treats an event with the already-applied version as stale", async () => {
    await processEvent(deps, makeEnvelope({ id: "x", version: 2 }));
    await expect(processEvent(deps, makeEnvelope({ id: "y", version: 2 }))).resolves.toBe("stale");
  });

  it("a worker that crashed mid-flight is recovered once its lease expires", async () => {
    // Simulate a crash: lease taken, never completed, never released.
    await store.begin("evt_1", clock);
    await expect(processEvent(deps, makeEnvelope())).rejects.toBeInstanceOf(InProgressError);
    clock += 45_000;
    await expect(processEvent(deps, makeEnvelope())).resolves.toBe("processed");
  });

  it("stops retrying when the caller reports there is no time left", async () => {
    downstream.behaviour = () => new DownstreamError("503", true, 503);
    await expect(processEvent({ ...deps, canWait: () => false }, makeEnvelope())).rejects.toThrow("503");
    expect(downstream.calls).toBe(1);
    expect(store.statusOf("evt_1")).toBeUndefined();
  });
});

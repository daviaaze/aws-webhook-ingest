import { describe, expect, it } from "vitest";
import { createLogger, errorFields } from "../src/shared/logger";
import { buildEmf, createMetrics } from "../src/shared/metrics";

describe("logger", () => {
  it("emits one JSON object per line with base and per-call fields", () => {
    const lines: string[] = [];
    const log = createLogger({ service: "svc" }, { sink: (l) => lines.push(l), now: () => new Date(0) });
    log.child({ correlationId: "c1" }).info("hello", { eventId: "e1" });
    expect(JSON.parse(lines[0] as string)).toEqual({
      level: "info",
      timestamp: "1970-01-01T00:00:00.000Z",
      message: "hello",
      service: "svc",
      correlationId: "c1",
      eventId: "e1",
    });
  });

  it("filters below the configured level, including in children", () => {
    const lines: string[] = [];
    const log = createLogger({}, { level: "warn", sink: (l) => lines.push(l) });
    log.info("no");
    log.child({ a: 1 }).info("no");
    log.child({ a: 1 }).warn("yes");
    expect(lines).toHaveLength(1);
  });

  it("serialises errors", () => {
    expect(errorFields(new RangeError("bad"))).toMatchObject({ errorName: "RangeError", errorMessage: "bad" });
    expect(errorFields("str")).toEqual({ errorMessage: "str" });
  });
});

describe("EMF metrics", () => {
  it("produces a valid embedded-metric-format document", () => {
    const doc = buildEmf("NS", "Processed", 1, "Count", { Service: "processor" }, 123);
    expect(doc).toEqual({
      _aws: {
        Timestamp: 123,
        CloudWatchMetrics: [
          { Namespace: "NS", Dimensions: [["Service"]], Metrics: [{ Name: "Processed", Unit: "Count" }] },
        ],
      },
      Service: "processor",
      Processed: 1,
    });
  });

  it("adds the service dimension and any extra dimensions", () => {
    const lines: string[] = [];
    const m = createMetrics("receiver", { sink: (l) => lines.push(l), now: () => 5 });
    m.put("SignatureRejected", 1, "Count", { Reason: "signature_mismatch" });
    const doc = JSON.parse(lines[0] as string) as { _aws: { CloudWatchMetrics: { Dimensions: string[][] }[] } };
    expect(doc._aws.CloudWatchMetrics[0]?.Dimensions).toEqual([["Service", "Reason"]]);
  });
});

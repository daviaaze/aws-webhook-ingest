import { describe, expect, it, vi } from "vitest";
import {
  DownstreamError,
  HttpDownstream,
  isRetryableDownstreamError,
  isRetryableStatus,
} from "../src/processor/downstream";
import { makeEvent } from "./helpers";

describe("HttpDownstream", () => {
  const ctx = { correlationId: "corr-1", attempt: 1 };
  const make = (status: number) => {
    const fetchImpl = vi.fn(() => Promise.resolve(new Response(null, { status })));
    return { fetchImpl, downstream: new HttpDownstream({ url: "https://d.example/hook", timeoutMs: 1000, fetchImpl }) };
  };

  it("sends the event id as Idempotency-Key and propagates the correlation id", async () => {
    const { fetchImpl, downstream } = make(204);
    await downstream.deliver(makeEvent({ id: "evt_9", version: 4 }), ctx);
    const [url, init] = fetchImpl.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("https://d.example/hook");
    expect(init.headers).toMatchObject({
      "idempotency-key": "evt_9",
      "x-correlation-id": "corr-1",
      "x-entity-version": "4",
    });
  });

  it.each([500, 502, 503, 429, 408])("classifies %i as retryable", async (status) => {
    const { downstream } = make(status);
    const err = await downstream.deliver(makeEvent(), ctx).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(DownstreamError);
    expect(isRetryableDownstreamError(err)).toBe(true);
  });

  it.each([400, 401, 404, 409, 422])("classifies %i as permanent", async (status) => {
    const { downstream } = make(status);
    const err = await downstream.deliver(makeEvent(), ctx).catch((e: unknown) => e);
    expect(isRetryableDownstreamError(err)).toBe(false);
  });

  it("treats network-level errors as transient", () => {
    expect(isRetryableDownstreamError(new TypeError("fetch failed"))).toBe(true);
    expect(isRetryableStatus(200)).toBe(false);
  });
});

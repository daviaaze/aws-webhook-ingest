import { describe, expect, it, vi } from "vitest";
import { computeDelayMs, retryWithBackoff } from "../src/shared/backoff";

describe("computeDelayMs (full jitter)", () => {
  const opts = { baseMs: 100, capMs: 1_000 };

  it("never exceeds base * 2^attempt below the cap", () => {
    const nearOne = () => 0.999999;
    expect(computeDelayMs(0, opts, nearOne)).toBeLessThanOrEqual(100);
    expect(computeDelayMs(1, opts, nearOne)).toBeLessThanOrEqual(200);
    expect(computeDelayMs(2, opts, nearOne)).toBeLessThanOrEqual(400);
    expect(computeDelayMs(2, opts, nearOne)).toBeGreaterThan(300);
  });

  it("is capped", () => {
    expect(computeDelayMs(20, opts, () => 0.999999)).toBeLessThanOrEqual(1_000);
    expect(computeDelayMs(20, opts, () => 0.999999)).toBeGreaterThan(900);
  });

  it("can be zero (full jitter spans [0, ceiling))", () => {
    expect(computeDelayMs(3, opts, () => 0)).toBe(0);
  });

  it("scales the random draw linearly", () => {
    expect(computeDelayMs(1, opts, () => 0.5)).toBe(100);
  });

  it("stays within bounds for many random draws", () => {
    for (let attempt = 0; attempt < 10; attempt++) {
      for (let i = 0; i < 200; i++) {
        const d = computeDelayMs(attempt, opts);
        expect(d).toBeGreaterThanOrEqual(0);
        expect(d).toBeLessThanOrEqual(Math.min(1_000, 100 * 2 ** attempt));
      }
    }
  });
});

describe("retryWithBackoff", () => {
  const base = { baseMs: 100, capMs: 1_000, maxAttempts: 4, rng: () => 0.5 };

  it("returns the first success without sleeping", async () => {
    const sleep = vi.fn(() => Promise.resolve());
    await expect(retryWithBackoff(() => Promise.resolve("ok"), { ...base, sleep })).resolves.toBe("ok");
    expect(sleep).not.toHaveBeenCalled();
  });

  it("retries transient failures with growing delays, then succeeds", async () => {
    const delays: number[] = [];
    let calls = 0;
    const result = await retryWithBackoff(
      (attempt) => {
        calls++;
        return attempt < 3 ? Promise.reject(new Error("boom")) : Promise.resolve("done");
      },
      { ...base, sleep: (ms) => (delays.push(ms), Promise.resolve()) },
    );
    expect(result).toBe("done");
    expect(calls).toBe(4);
    expect(delays).toEqual([50, 100, 200]); // rng 0.5 * min(cap, 100 * 2^n)
  });

  it("gives up after maxAttempts and throws the last error", async () => {
    let calls = 0;
    const err = retryWithBackoff(() => Promise.reject(new Error(`fail ${++calls}`)), {
      ...base,
      sleep: () => Promise.resolve(),
    });
    await expect(err).rejects.toThrow("fail 4");
    expect(calls).toBe(4);
  });

  it("does not retry non-retryable errors", async () => {
    let calls = 0;
    await expect(
      retryWithBackoff(() => Promise.reject(new Error(`fatal ${++calls}`)), {
        ...base,
        isRetryable: () => false,
        sleep: () => Promise.resolve(),
      }),
    ).rejects.toThrow("fatal 1");
    expect(calls).toBe(1);
  });

  it("stops early when the caller says there is no time to wait", async () => {
    const sleep = vi.fn(() => Promise.resolve());
    let calls = 0;
    await expect(
      retryWithBackoff(() => Promise.reject(new Error(`e${++calls}`)), { ...base, canWait: () => false, sleep }),
    ).rejects.toThrow("e1");
    expect(sleep).not.toHaveBeenCalled();
  });

  it("reports each retry", async () => {
    const seen: { attempt: number; delayMs: number }[] = [];
    await retryWithBackoff((attempt) => (attempt < 2 ? Promise.reject(new Error("x")) : Promise.resolve()), {
      ...base,
      sleep: () => Promise.resolve(),
      onRetry: ({ attempt, delayMs }) => seen.push({ attempt, delayMs }),
    });
    expect(seen).toEqual([
      { attempt: 1, delayMs: 50 },
      { attempt: 2, delayMs: 100 },
    ]);
  });
});

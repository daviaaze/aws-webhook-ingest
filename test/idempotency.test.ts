import { beforeEach, describe, expect, it } from "vitest";
import { LockLostError } from "../src/processor/idempotency";
import { InMemoryIdempotencyStore } from "../src/processor/memory-store";

const LEASE = 30_000;
const RETENTION = 3_600_000;
let n = 0;
const makeStore = () => new InMemoryIdempotencyStore({ leaseMs: LEASE, retentionMs: RETENTION }, () => `tok-${++n}`);

describe("idempotency state machine", () => {
  let store: InMemoryIdempotencyStore;
  beforeEach(() => {
    n = 0;
    store = makeStore();
  });

  it("absent -> IN_PROGRESS on first begin", async () => {
    const r = await store.begin("k", 0);
    expect(r).toEqual({ outcome: "acquired", token: "tok-1" });
    expect(store.statusOf("k")).toBe("IN_PROGRESS");
  });

  it("a live lease blocks a second worker", async () => {
    await store.begin("k", 0);
    expect(await store.begin("k", LEASE - 1)).toEqual({ outcome: "in_progress" });
  });

  it("IN_PROGRESS -> COMPLETED, after which duplicates are recognised", async () => {
    const r = await store.begin("k", 0);
    if (r.outcome !== "acquired") throw new Error("expected acquired");
    await store.complete("k", r.token, 10);
    expect(store.statusOf("k")).toBe("COMPLETED");
    expect(await store.begin("k", 20)).toEqual({ outcome: "completed" });
    // even long after the original lease would have expired
    expect(await store.begin("k", LEASE * 10)).toEqual({ outcome: "completed" });
  });

  it("an expired lease (crashed worker) can be taken over", async () => {
    await store.begin("k", 0);
    const takeover = await store.begin("k", LEASE);
    expect(takeover).toEqual({ outcome: "acquired", token: "tok-2" });
  });

  it("the previous owner cannot complete after being taken over", async () => {
    const first = await store.begin("k", 0);
    await store.begin("k", LEASE); // takeover
    if (first.outcome !== "acquired") throw new Error("expected acquired");
    await expect(store.complete("k", first.token, LEASE + 1)).rejects.toBeInstanceOf(LockLostError);
  });

  it("release removes the record so a retry can start immediately", async () => {
    const r = await store.begin("k", 0);
    if (r.outcome !== "acquired") throw new Error("expected acquired");
    await store.release("k", r.token);
    expect(store.statusOf("k")).toBeUndefined();
    expect((await store.begin("k", 1)).outcome).toBe("acquired");
  });

  it("release with a stale token does not drop someone else's lease", async () => {
    const first = await store.begin("k", 0);
    await store.begin("k", LEASE); // takeover by tok-2
    if (first.outcome !== "acquired") throw new Error("expected acquired");
    await store.release("k", first.token);
    expect(store.statusOf("k")).toBe("IN_PROGRESS");
    expect(await store.begin("k", LEASE + 1)).toEqual({ outcome: "in_progress" });
  });

  it("completed records expire after the retention period (TTL)", async () => {
    const r = await store.begin("k", 0);
    if (r.outcome !== "acquired") throw new Error("expected acquired");
    await store.complete("k", r.token, 0);
    expect(await store.begin("k", RETENTION - 1)).toEqual({ outcome: "completed" });
    expect((await store.begin("k", RETENTION)).outcome).toBe("acquired");
  });

  it("keys are independent", async () => {
    await store.begin("a", 0);
    expect((await store.begin("b", 0)).outcome).toBe("acquired");
  });
});

describe("version guard", () => {
  it("only ever raises the high-water mark", async () => {
    const store = makeStore();
    expect(await store.highWaterMark("e")).toBeUndefined();
    await store.advance("e", 3);
    await store.advance("e", 2);
    expect(await store.highWaterMark("e")).toBe(3);
    await store.advance("e", 5);
    expect(await store.highWaterMark("e")).toBe(5);
  });
});

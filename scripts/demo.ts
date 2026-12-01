/**
 * Local, offline demo: runs the REAL receiver and processor handlers against an
 * in-memory SQS lookalike, in-memory idempotency store and a scripted downstream.
 * No AWS account, network or credentials involved.
 *
 *   pnpm demo
 */
import type { APIGatewayProxyEventV2 } from "aws-lambda";
import { DownstreamError, type Downstream } from "../src/processor/downstream";
import { createProcessorHandler } from "../src/processor/handler";
import { InMemoryIdempotencyStore } from "../src/processor/memory-store";
import { createReceiver } from "../src/receiver/handler";
import { createLogger } from "../src/shared/logger";
import { buildSignatureHeader } from "../src/shared/signature";
import type { WebhookEvent } from "../src/shared/types";
import { SimQueue } from "./lib/sim-queue";

const SECRET = "demo-secret";
const verbose = process.argv.includes("--verbose");

// ---- simulated world ------------------------------------------------------------
let clockMs = Date.parse("2026-01-01T12:00:00Z");
const metricTotals = new Map<string, number>();
const logger = createLogger(
  { service: "demo" },
  { level: "info", sink: (line) => verbose && console.log("    " + line), now: () => new Date(clockMs) },
);
const metrics = { put: (name: string, value: number) => void metricTotals.set(name, (metricTotals.get(name) ?? 0) + value) };

const queue = new SimQueue(3);
const store = new InMemoryIdempotencyStore({ leaseMs: 45_000, retentionMs: 7 * 86_400_000 });

/** Scripted downstream: remembers what was applied and fails on demand. */
class ScriptedDownstream implements Downstream {
  readonly applied: string[] = [];
  readonly calls = new Map<string, number>();
  /** event id -> number of calls that should fail (Infinity = outage) */
  readonly failures = new Map<string, number>();

  deliver(event: WebhookEvent): Promise<void> {
    this.calls.set(event.id, (this.calls.get(event.id) ?? 0) + 1);
    const left = this.failures.get(event.id) ?? 0;
    if (left > 0) {
      this.failures.set(event.id, left - 1);
      return Promise.reject(new DownstreamError("503 service unavailable", true, 503));
    }
    this.applied.push(`${event.entityId}@v${event.version} (${event.id})`);
    return Promise.resolve();
  }
}
const downstream = new ScriptedDownstream();
const backoffDelays: number[] = [];

const receiver = createReceiver({
  getSecrets: () => Promise.resolve([SECRET]),
  enqueue: (envelope) => (queue.send(JSON.stringify(envelope)), Promise.resolve()),
  logger,
  metrics,
  now: () => clockMs,
});

const processor = createProcessorHandler({
  store,
  guard: store,
  downstream,
  downstreamTimeoutMs: 5_000,
  backoff: { maxAttempts: 3, baseMs: 200, capMs: 2_000 },
  logger,
  metrics,
  now: () => clockMs,
  sleep: (ms) => (backoffDelays.push(ms), Promise.resolve()), // do not actually wait
});

// ---- helpers --------------------------------------------------------------------
function webhook(event: Partial<WebhookEvent> & Pick<WebhookEvent, "id" | "entityId" | "version">, opts: { secret?: string; ageSeconds?: number } = {}) {
  const body = JSON.stringify({ type: "booking.updated", occurredAt: new Date(clockMs).toISOString(), data: {}, ...event });
  const ts = Math.floor(clockMs / 1000) - (opts.ageSeconds ?? 0);
  return {
    version: "2.0",
    headers: { "x-signature": buildSignatureHeader(opts.secret ?? SECRET, ts, body) },
    body,
    isBase64Encoded: false,
    requestContext: { requestId: `req-${event.id}` },
  } as unknown as APIGatewayProxyEventV2;
}

async function post(label: string, event: Parameters<typeof webhook>[0], opts?: Parameters<typeof webhook>[1]): Promise<void> {
  const res = await receiver(webhook(event, opts));
  console.log(`  POST ${label.padEnd(34)} -> ${res.statusCode}`);
}

async function drain(label: string): Promise<void> {
  console.log(`  -- consumer: ${label}`);
  while (queue.depth > 0) {
    const { taken, records } = queue.receive(10);
    const res = await processor({ Records: records }, { getRemainingTimeInMillis: () => 30_000 });
    const dead = queue.settle(taken, res);
    for (const r of records) {
      const failed = res.batchItemFailures.some((f) => f.itemIdentifier === r.messageId);
      const eventId = (JSON.parse(r.body) as { event: { id: string } }).event.id;
      const note = !failed ? "ok" : dead.includes(r.messageId) ? "FAILED -> DLQ" : "FAILED -> retry";
      console.log(`     ${r.messageId} ${eventId.padEnd(8)} receive#${r.attributes.ApproximateReceiveCount}  ${note}`);
    }
    clockMs += 1_000;
  }
}

function check(name: string, ok: boolean): void {
  console.log(`  [${ok ? "PASS" : "FAIL"}] ${name}`);
  if (!ok) process.exitCode = 1;
}

// ---- scenario -------------------------------------------------------------------
console.log("1. Webhooks arrive (signed by the provider)");
await post("booking A v1", { id: "evt_a1", entityId: "A", version: 1 });
await post("booking A v2", { id: "evt_a2", entityId: "A", version: 2 });
await post("booking A v2 (provider retry)", { id: "evt_a2", entityId: "A", version: 2 }); // duplicate
await post("booking B v2 (arrives BEFORE v1)", { id: "evt_b2", entityId: "B", version: 2 }); // out of order, different batches
await post("booking E v2 (same batch as v1)", { id: "evt_e2", entityId: "E", version: 2 });
await post("booking E v1", { id: "evt_e1", entityId: "E", version: 1 });
await post("booking C v1 (downstream flaky)", { id: "evt_c1", entityId: "C", version: 1 });
await post("booking D v1 (downstream outage)", { id: "evt_d1", entityId: "D", version: 1 });
await post("forged signature", { id: "evt_x", entityId: "X", version: 1 }, { secret: "wrong" });
await post("replay of 1h-old request", { id: "evt_old", entityId: "X", version: 1 }, { ageSeconds: 3600 });
downstream.failures.set("evt_c1", 2); // 2 transient failures, third try succeeds
downstream.failures.set("evt_d1", Infinity); // downstream is down for D

console.log("\n2. Consumer drains the queue");
await drain("first pass");
console.log("  ...the late B v1 finally shows up");
await post("booking B v1 (late)", { id: "evt_b1", entityId: "B", version: 1 });
await drain("second pass");
// At-least-once delivery: SQS hands out a message that was already processed again.
queue.redeliverCopy("msg-dup", JSON.stringify({ correlationId: "req-evt_a1", receivedAt: "x", event: { id: "evt_a1", type: "t", entityId: "A", version: 1, occurredAt: new Date(clockMs).toISOString() } }));
await drain("SQS redelivers evt_a1 (at-least-once)");

console.log("\n3. Operator: downstream recovers, DLQ is reconciled and redriven");
console.log(`  DLQ holds ${queue.dlq.length} message(s): ${queue.dlq.map((m) => (JSON.parse(m.body) as { event: { id: string } }).event.id).join(", ")}`);
for (const m of queue.dlq) {
  const id = (JSON.parse(m.body) as { event: { id: string } }).event.id;
  console.log(`  reconcile ${id}: ${store.statusOf(id) === "COMPLETED" ? "already applied -> purge" : "not applied -> redrive"}`);
}
downstream.failures.clear();
console.log(`  redriven: ${queue.redriveAll()}`);
await drain("after redrive");

// ---- verdict --------------------------------------------------------------------
console.log("\n4. What the downstream actually saw (in order):");
for (const a of downstream.applied) console.log(`  ${a}`);

console.log("\n5. Checks");
const count = (needle: string) => downstream.applied.filter((a) => a.includes(needle)).length;
check("duplicate webhook + redelivery applied exactly once (evt_a2, evt_a1)", count("evt_a2") === 1 && count("evt_a1") === 1);
check("late v1 for B (after v2 was applied) was dropped as stale", count("evt_b2") === 1 && count("evt_b1") === 0);
check("reordered v2,v1 of E inside one batch were applied in version order", downstream.applied.indexOf("E@v1 (evt_e1)") >= 0 && downstream.applied.indexOf("E@v1 (evt_e1)") < downstream.applied.indexOf("E@v2 (evt_e2)"));
check("transient failures retried in-process with jittered backoff", downstream.calls.get("evt_c1") === 3 && count("evt_c1") === 1 && backoffDelays.length >= 2);
check("poison event was received exactly maxReceiveCount (3) times before dead-lettering", metricTotals.get("RecordFailed") === 3);
check("redrive applied the dead-lettered event once the downstream healed", count("evt_d1") === 1);
check("forged and replayed requests never reached the queue", metricTotals.get("SignatureRejected") === 2);
check("queue and DLQ are empty at the end", queue.depth === 0 && queue.dlq.length === 0);

console.log("\nMetrics (EMF in real runs):", Object.fromEntries([...metricTotals].sort()));
console.log(`Backoff delays that would have been slept (ms): ${backoffDelays.join(", ")}`);
if (process.exitCode) console.log("\nDEMO FAILED");
else console.log("\nDemo OK. Re-run with --verbose to see the structured JSON logs.");

# Idempotent webhook ingestion on AWS serverless

A small, complete reference implementation of a pattern that comes up in every supplier/partner integration:
**accept webhooks reliably, acknowledge them fast, and apply each event once, even though everything between the
provider and your database delivers at-least-once.**

TypeScript (strict) · Node 22 · AWS Lambda · API Gateway HTTP API · SQS · DynamoDB · Pulumi · Vitest

> **Status:** the code, unit tests and local demo run offline. The Pulumi program is type-checked and tested
> against Pulumi's mock engine, but **has never been deployed** to a real AWS account. See
> [What is verified, and what is not](#what-is-verified-and-what-is-not).

## What it demonstrates

| Concern | How it is handled |
| --- | --- |
| Authenticity + replay | HMAC-SHA256 over `timestamp.body`, constant-time compare, 5 min tolerance, secret rotation |
| Fast acknowledgement | Receiver only verifies, validates and enqueues; answers `202` |
| Duplicates (provider retries, SQS redelivery, redrive) | DynamoDB **conditional put** with lease (`IN_PROGRESS`) and `COMPLETED` state, TTL cleanup |
| Crashed workers | Lease expiry lets another worker take over; owner token prevents a stale worker from overwriting |
| Out-of-order events | Per-entity version high-water mark; same-entity events in a batch run in version order |
| Flaky downstream | In-process exponential backoff with full jitter, bounded by remaining Lambda time |
| Poison messages | SQS `maxReceiveCount` -> DLQ, `ReportBatchItemFailures` so healthy messages are not retried |
| Recovery | `reconcile` script: classify DLQ vs idempotency table, purge already-applied, native redrive |
| Observability | JSON logs with correlation id, CloudWatch EMF metrics, alarms (DLQ depth, processor errors, queue age, receiver errors) |
| Infra | Pulumi (TypeScript): HTTP API, queues, table, secret, per-function least-privilege IAM, alarms |

Why these choices (SQS standard vs FIFO, DLQ + reconcile, timing contract, ...) and their trade-offs:
**[docs/decisions.md](docs/decisions.md)**.

## Architecture

```mermaid
flowchart LR
    P([Webhook provider]) -- "POST /webhooks<br/>X-Signature: t=..,v1=.." --> APIGW[API Gateway<br/>HTTP API]
    APIGW --> R["receiver Lambda<br/>verify HMAC + timestamp<br/>validate, enqueue"]
    R -. "GetSecretValue (cached)" .-> SM[(Secrets Manager)]
    R -- "SendMessage" --> Q[[SQS standard queue]]
    R -- "202 Accepted" --> P
    Q -- "batch of 10<br/>ReportBatchItemFailures" --> W["processor Lambda"]
    W <-- "conditional put / update<br/>EVT# lease, ENT# version" --> D[(DynamoDB<br/>idempotency + TTL)]
    W -- "POST + Idempotency-Key<br/>backoff + jitter" --> X([Downstream API])
    Q -- "after maxReceiveCount" --> DLQ[[Dead-letter queue]]
    DLQ -. "reconcile / redrive script" .-> Q
    DLQ --> A{{CloudWatch alarms}}
    W --> A
```

```
 provider                receiver                  SQS                  processor                 downstream
    |  POST (signed)        |                        |                       |                         |
    |---------------------->| verify, validate       |                       |                         |
    |                       |---- SendMessage ------>|                       |                         |
    |<------ 202 -----------|                        |---- batch ----------->| begin() conditional put |
    |                                                |                       |  duplicate? -> skip     |
    |   (provider retries? same event id)            |                       |  stale version? -> skip |
    |---------------------->| ... enqueues again --->|---- batch ----------->| deliver w/ backoff ---->|
    |                                                |                       |<------- 2xx / 5xx ------|
    |                                                |<-- batchItemFailures -| complete() / release()  |
    |                                                |--- after N receives -> DLQ -> alarm -> reconcile |
```

### Event lifecycle (idempotency state machine)

```
(absent) --begin--> IN_PROGRESS --complete--> COMPLETED --TTL--> (absent)
                       |   ^
              release  |   | begin allowed only when the lease has expired
                       v   |
                    (absent)
```

* `begin` is one conditional write, so two concurrent copies cannot both win.
* A copy that finds `COMPLETED` is acknowledged as a no-op. A copy that finds a live `IN_PROGRESS` is *failed* and
  retried by SQS later (the first worker might still crash).
* Details and the reasoning: [ADR-003](docs/decisions.md#adr-003-idempotency-record-conditional-put-lease-ttl).

## Quick start

Requirements: Node 22+, pnpm 10 (`corepack enable` is enough). No AWS account needed for any of this.

```bash
pnpm install
pnpm test          # unit tests (+ offline Pulumi checks)
pnpm typecheck     # functions, scripts, tests and the Pulumi program
pnpm lint
pnpm demo          # local end-to-end simulation (add --verbose for the JSON logs)
pnpm build         # bundles dist/receiver and dist/processor (what Pulumi zips)
```

### The demo

`pnpm demo` runs the real receiver and processor handlers against an in-memory SQS lookalike, the in-memory
idempotency store and a scripted downstream. It simulates, then asserts:

* a **duplicate** webhook (provider retry) and an SQS **redelivery** of an already-processed message: applied once;
* **out-of-order** events: a late `v1` after `v2` was applied is dropped; a reordered `v2,v1` inside a batch is
  applied in version order;
* a **flaky downstream** (two 503s then success): retried in-process with jittered backoff;
* a **downstream outage**: the message fails three times, lands in the DLQ, and is redriven after recovery;
* a **forged** signature and a **replayed** (1 hour old) request: `401`, never enqueued.

It exits non-zero if any expectation fails, and CI runs it as a smoke test.

### Tests

`pnpm test` (vitest, ~120 tests, a few seconds) covers:

| Area | File |
| --- | --- |
| Signature verification: tamper, wrong secret, tolerance boundaries, `t` rewriting, rotation, malformed headers | `test/signature.test.ts` |
| Idempotency state machine: acquire, in-progress, complete, lease takeover, stale owner, release, TTL expiry | `test/idempotency.test.ts` |
| Processing flow: duplicates, concurrent copies, transient/permanent errors, crash recovery, stale versions | `test/process-event.test.ts` |
| DynamoDB store: exact conditional expressions and error mapping (AWS SDK v3 mocked with `aws-sdk-client-mock`) | `test/dynamo-store.test.ts` |
| Backoff and jitter bounds, retry policy | `test/backoff.test.ts` |
| Batch-failure mapping, per-entity ordering, malformed messages | `test/batch.test.ts` |
| Receiver HTTP contract (202/400/401/413/500), correlation id handling | `test/receiver.test.ts` |
| Downstream error classification | `test/downstream.test.ts` |
| DLQ reconcile classification, purge safety, redrive | `test/reconcile.test.ts` |
| Logger and EMF output | `test/observability.test.ts` |
| Pulumi program (mock engine): DLQ wiring, partial batch failures, timing contract, least-privilege IAM, alarms | `infra/test/infra.test.ts` |

## Behaviour contract

### Receiver (`POST /webhooks`)

| Status | When | Provider should |
| --- | --- | --- |
| `202` | Signature valid, body is a valid event, enqueued | stop retrying |
| `400` | Signed, but not a valid event (`id`, `type`, `entityId`, integer `version`, ISO `occurredAt`) | fix the payload |
| `401` | Missing/malformed/expired/mismatching signature | check secret and clock |
| `413` | Body over 200 KiB | send less |
| `500` | Could not enqueue or load the secret | retry (the processor dedupes) |

Event shape:

```json
{ "id": "evt_123", "type": "booking.updated", "entityId": "booking_9", "version": 4,
  "occurredAt": "2026-01-01T12:00:00Z", "data": { "status": "confirmed" } }
```

Signing a test request (Node, no extra tools):

```bash
SECRET='your-shared-secret'
URL='https://<api-id>.execute-api.<region>.amazonaws.com/webhooks'   # `pulumi stack output webhookUrl`
BODY='{"id":"evt_1","type":"booking.updated","entityId":"booking_1","version":1,"occurredAt":"2026-01-01T12:00:00Z"}'
SIG=$(node -e 'const c=require("node:crypto");const [s,b]=process.argv.slice(1);const t=Math.floor(Date.now()/1000);console.log(`t=${t},v1=${c.createHmac("sha256",s).update(`${t}.${b}`).digest("hex")}`)' "$SECRET" "$BODY")
curl -i -X POST "$URL" -H "content-type: application/json" -H "x-signature: $SIG" -d "$BODY"
```

### Processor

* Delivers each event with `POST` to `DOWNSTREAM_URL`, headers `Idempotency-Key: <event id>`,
  `X-Entity-Version`, `X-Correlation-Id`. 2xx = success; 408/425/429/5xx and network errors are retried;
  other 4xx fail immediately.
* Reports failures per message (`batchItemFailures`); the rest of the batch is deleted from the queue.

## Observability

**Logs** (one JSON object per line). Common fields: `level`, `timestamp`, `message`, `service`, `correlationId`;
processor adds `eventId`, `entityId`, `version`, `messageId`, `receiveCount`. Example Logs Insights query:

```
fields @timestamp, message, eventId, errorMessage
| filter correlationId = "req-abc123"
| sort @timestamp asc
```

**Metrics** (namespace `WebhookIngest`, EMF, dimension `Service`):

| Service | Metrics |
| --- | --- |
| receiver | `Accepted`, `SignatureRejected` (+`Reason`), `PayloadRejected`, `EnqueueFailure` |
| processor | `Processed`, `DuplicateSkipped`, `StaleSkipped`, `InProgressConflict`, `DownstreamRetry`, `RecordFailed` |

**Alarms** (SNS topic, optional email): DLQ depth >= 1, processor Lambda errors, oldest queue message > 15 min,
receiver Lambda errors.

## Deploy (documented, not executed here)

Nothing in this repository deploys anything on its own, and it was written without AWS credentials.
When you do want to try it in **your own sandbox account**:

```bash
pnpm install && pnpm build                      # creates dist/receiver and dist/processor
cd infra
pulumi login                                    # or: pulumi login --local
pulumi stack init dev
pulumi config set aws:region us-east-1
pulumi config set downstreamUrl https://downstream.example.com/events
pulumi config set --secret webhookSecret "$(node -e 'console.log(require("node:crypto").randomBytes(32).toString("hex"))')"
pulumi config set alarmEmail you@example.com    # optional
pulumi preview                                  # read this before the next command
pulumi up
```

Outputs: `webhookUrl`, `queueUrl`, `dlqUrl`, `tableName`. Tear down with `pulumi destroy`.
`infra/Pulumi.example.yaml` shows the configuration keys; real `Pulumi.<stack>.yaml` files are git-ignored.

**Rotating the signing secret:** set `webhookSecret` to two lines (`new` then `old`), `pulumi up`, switch the
provider to the new secret, then remove the old line. The receiver picks it up within 5 minutes (cache TTL).

### Operating it: handling the DLQ

The DLQ alarm fired. After the downstream problem is fixed:

```bash
export AWS_REGION=us-east-1   # plus credentials for the account
DLQ=$(pulumi -C infra stack output dlqUrl); TABLE=$(pulumi -C infra stack output tableName)

pnpm reconcile inspect --dlq-url "$DLQ" --table "$TABLE"    # read-only: already_completed / pending / unparseable
pnpm reconcile purge   --dlq-url "$DLQ" --table "$TABLE"    # delete only events that were in fact applied
pnpm reconcile redrive --dlq-url "$DLQ" --rate 5 --yes      # SQS-native move back to the main queue, 5 msg/s
```

`unparseable` messages are never redriven; look at them by hand (`aws sqs receive-message`). Redrive is safe to
repeat because the processor is idempotent.

## Project layout

```
src/
  shared/      signature, backoff+jitter, logger, EMF metrics, event types, env helpers
  receiver/    handler (HTTP contract), SQS enqueue, Secrets Manager provider, Lambda entrypoint
  processor/   handler (batch + ordering), processEvent (flow), idempotency (state machine contract),
               dynamo-store (production), memory-store (tests/demo), downstream (HTTP), batch mapping
  ops/         DLQ reconcile + redrive library
scripts/       build (esbuild), demo (+ lib/sim-queue), reconcile CLI
infra/         Pulumi program, Pulumi.yaml, offline mock tests
docs/          decisions.md (ADRs)
test/          unit tests
```

## Limits and what is not covered

Be aware of these before reusing the pattern:

* **At-least-once downstream delivery.** A crash after the downstream accepted the call but before `COMPLETED` is
  written causes a second delivery. Exactly-once side effects need the downstream to honour `Idempotency-Key` /
  `X-Entity-Version`. ([ADR-003](docs/decisions.md#adr-003-idempotency-record-conditional-put-lease-ttl))
* **Ordering is best effort.** Stale events are dropped using a version high-water mark, but the
  check-then-advance is not atomic across concurrent Lambda instances.
  ([ADR-008](docs/decisions.md#adr-008-out-of-order-events-version-high-water-mark))
* **Idempotency horizon.** Duplicates arriving after the retention TTL (default 7 days) are processed again.
* **Permanent failures** consume all `maxReceiveCount` receives before reaching the DLQ.
* **Payload size** is capped at 200 KiB (SQS 256 KiB limit). No claim-check via S3.
* **Provider specifics.** The signature scheme is a common Stripe-style pattern, not any specific provider's.
  No provider-side IP allow-listing, no mTLS.
* **No WAF / per-client rate limiting.** Only coarse stage throttling (burst 100, 50 rps) in the example stack.
* **Single region, single tenant**, no cross-region failover, no point-in-time recovery on the table (the data is
  ephemeral by design).
* **No tracing** (X-Ray/OpenTelemetry), only correlation ids in logs and headers.
* **No DLQ automation.** The alarm notifies a human; nothing redrives on its own. That is deliberate.
* **Cost** is not modelled; with on-demand DynamoDB and Lambda it scales linearly with event count, but verify with
  the AWS pricing calculator before production use.

## What is verified, and what is not

Verified locally (Node 22 target, run on a newer Node; see `pnpm test`, `pnpm typecheck`, `pnpm lint`, `pnpm demo`):

* unit tests for signature, idempotency state machine, processing flow, backoff/jitter, batch-failure mapping,
  receiver contract, reconcile logic;
* the Pulumi program type-checks and satisfies the offline mock-engine assertions;
* the Lambda bundles build and export their handlers.

**Not verified** (no AWS account or credentials were used):

* `pulumi preview` / `pulumi up` against real AWS; real provider schema acceptance of every argument;
* the DynamoDB conditional expressions against real DynamoDB or DynamoDB Local (they are asserted as strings
  against a mocked client; the semantics are mirrored by the in-memory store, which is not the same thing);
* real SQS behaviour (visibility timeouts, `maxReceiveCount`, partial batch responses, `StartMessageMoveTask`);
  the demo uses a simplified simulator without visibility timeouts;
* IAM policies in practice (a missing permission would only show up at runtime), API Gateway integration,
  alarms firing, and EMF metrics appearing in CloudWatch;
* load or latency characteristics;
* the GitHub Actions workflow has never run.

## License

[MIT](LICENSE)

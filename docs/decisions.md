# Architecture decisions

Short ADRs for the choices that shape this project. Each one lists what was chosen, why, and what it costs.
Status of all records: **accepted**.

- [ADR-001 SQS standard + idempotency keys, not FIFO](#adr-001-sqs-standard--idempotency-keys-not-fifo)
- [ADR-002 Acknowledge fast (202) and decouple with a queue](#adr-002-acknowledge-fast-202-and-decouple-with-a-queue)
- [ADR-003 Idempotency record: conditional put, lease, TTL](#adr-003-idempotency-record-conditional-put-lease-ttl)
- [ADR-004 Timing contract: timeout < lease < visibility timeout](#adr-004-timing-contract-timeout--lease--visibility-timeout)
- [ADR-005 Retries in two layers, with jitter](#adr-005-retries-in-two-layers-with-jitter)
- [ADR-006 DLQ + reconcile/redrive instead of infinite retries](#adr-006-dlq--reconcileredrive-instead-of-infinite-retries)
- [ADR-007 Partial batch failures](#adr-007-partial-batch-failures)
- [ADR-008 Out-of-order events: version high-water mark](#adr-008-out-of-order-events-version-high-water-mark)
- [ADR-009 Signature scheme: HMAC-SHA256 over `timestamp.body`](#adr-009-signature-scheme-hmac-sha256-over-timestampbody)
- [ADR-010 EMF metrics, structured logs, Pulumi](#adr-010-emf-metrics-structured-logs-pulumi)

---

## ADR-001 SQS standard + idempotency keys, not FIFO

**Context.** Webhook providers deliver at-least-once: they retry on timeouts and 5xx, sometimes minutes or hours
later, and they do not guarantee ordering. Whatever sits behind the endpoint must tolerate duplicates and
reordering regardless of the queue type.

**Decision.** Use an SQS **standard** queue and make the *consumer* idempotent, keyed by the provider's event id
(ADR-003). Handle ordering explicitly with entity versions (ADR-008).

**Why not FIFO.**

- *FIFO deduplication does not solve the real problem.* Its deduplication window is 5 minutes and it only
  covers duplicate **sends to the queue**. Provider retries can arrive later than that, and a message can still be
  *delivered to the consumer* more than once (visibility timeout expiry, Lambda retry after a crash). The consumer
  needs an idempotency record either way; with it, FIFO's dedup adds nothing.
- *A poison message blocks its message group.* In FIFO, ordering means a failing message stalls every later message
  of the same group until it succeeds or is dead-lettered. With a webhook provider that sends many entities this
  turns one bad event into head-of-line blocking. (Standard queue: it is retried independently, the rest flows.)
- *Throughput and scaling.* FIFO has lower default throughput quotas and Lambda concurrency per FIFO queue is
  bounded by the number of active message groups. Standard queues scale out freely (and the event source mapping
  can still be capped with `maximumConcurrency`). Check current quotas for exact numbers.
- *Ordering would have to be reconstructed anyway.* The receiver has no trustworthy ordering to hand to FIFO: it
  sees HTTP requests in arrival order, not in the order the provider produced the events. Ordering information
  has to come from the payload (a per-entity `version`), and once you have that, you can enforce it without FIFO.

**Consequences.**

- (+) Simpler, cheaper, higher ceiling, no head-of-line blocking, one mechanism (idempotency) for all duplicate
  sources: provider retries, SQS redelivery, DLQ redrive, operator replays.
- (-) The consumer owns correctness: it needs a store (DynamoDB), a state machine and tests for it.
- (-) Ordering is "best effort + last-writer-wins by version", not strict sequencing (see ADR-008). If a downstream
  needs strict per-entity sequencing of *side effects* and cannot enforce versions itself, FIFO with a
  message group per entity (or Kinesis/Kafka partitions) is the right tool, and this project is the wrong shape.

---

## ADR-002 Acknowledge fast (202) and decouple with a queue

**Decision.** API Gateway HTTP API -> `receiver` Lambda, which only (1) verifies the signature, (2) validates the
shape, (3) puts the event on SQS and answers `202`. All real work happens in the `processor`.

**Why.** Providers treat slow responses as failures and retry, which amplifies load exactly when the downstream
is struggling. Persisting to SQS (durable, multi-AZ) before answering means a downstream outage never turns into
lost webhooks, and the processor can be throttled (`maximumConcurrency`) independently of inbound traffic.

**Trade-offs.**

- `202` means "durably accepted", **not** "applied". Failures after that point are invisible to the provider and must
  be handled by us: DLQ, alarms, reconcile.
- If the enqueue fails the receiver answers `500` so the provider retries. No local buffering: it would be
  another thing to get wrong.
- The receiver does **not** deduplicate. Duplicates are cheap to enqueue and are removed at the single place
  that can do it correctly (the processor). A check in the receiver would only be an optimisation with its own
  race conditions.
- Messages over ~200 KiB are rejected with `413` (SQS limit is 256 KiB). Large payloads would need the claim-check
  pattern (store in S3, enqueue a pointer); not implemented.

---

## ADR-003 Idempotency record: conditional put, lease, TTL

**Decision.** One DynamoDB item per event id (`EVT#<id>`), written with a **single conditional `PutItem`**:

```
(absent) --begin--> IN_PROGRESS --complete--> COMPLETED --TTL--> (absent)
                       |   ^
              release  |   | begin allowed only if lease expired
                       v   |
                    (absent)
```

`begin` succeeds only if: the item does not exist, **or** its `expiresAt` is in the past (TTL deletion is lazy, so
an expired item may still be present), **or** it is `IN_PROGRESS` with an expired lease.

**Why a lease and not just a flag.** "Insert a marker, process, mark done" has a hole: if the worker dies after the
insert, the marker blocks that event forever. The lease (`lockExpiresAt`) bounds how long a crashed worker can
block it. `complete` and `release` are conditional on the owner's `lockToken`, so a worker that was slow, lost its
lease and was replaced cannot overwrite the new owner's state (it gets `LockLostError`).

**Why `COMPLETED` is a separate state.** Duplicates of finished work are acknowledged immediately with no
downstream call. Duplicates of *running* work are *not* acknowledged: they fail the SQS item (`InProgressError`)
and are retried later, because if the first worker crashes, someone must still do the job. After a retry they see
`COMPLETED` and become no-ops.

**Failure handling.** If the downstream call fails, the lease is released (conditional delete) so the SQS retry
can start immediately instead of waiting for the lease to expire.

**TTL.** `expiresAt` (epoch seconds) = now + retention (default 7 days). Retention must exceed the longest
plausible gap between the first delivery and the last duplicate: provider retry horizon, SQS retention (4 days),
DLQ retention (14 days) and the time an operator needs to redrive. A duplicate arriving after expiry is processed
again; that is the documented limit of the guarantee. Raise `RETENTION_SECONDS` if a provider retries for longer.

**Exactly-once?** No. This gives *effectively-once* **recording**, and at-least-once **delivery** to the
downstream: a crash between "downstream accepted" and `complete` causes a second delivery. That is why the event
id is also sent as `Idempotency-Key` and the version as `X-Entity-Version`: defence in depth for downstreams that
can use them. Truly exactly-once side effects require the downstream to take part.

**Trade-offs.** One extra DynamoDB write+update per event (on-demand billing; cost is linear and small), plus a read
on contention. A DynamoDB outage stops processing; messages stay in the queue.

---

## ADR-004 Timing contract: timeout < lease < visibility timeout

Three clocks interact and must be ordered:

| Setting | Value | Rule |
| --- | --- | --- |
| Processor Lambda timeout | 30 s | upper bound of one invocation |
| Idempotency lease | 45 s | **greater** than the timeout: a live worker never loses its lease to a takeover while it is still running |
| Queue visibility timeout | 180 s | **at least 6x** the function timeout (AWS guidance for Lambda event sources) and greater than the lease, so a crashed invocation's message reappears only after its lease has expired |

The in-process retry loop also stops early when the remaining Lambda time cannot fit another delay plus a
downstream call (`getRemainingTimeInMillis`), so the invocation fails cleanly (and releases the lease) rather than
being killed mid-flight. These values are constants in `infra/index.ts` and asserted in `infra/test/infra.test.ts`.

---

## ADR-005 Retries in two layers, with jitter

1. **In-process**, per message: up to 4 attempts with exponential backoff and **full jitter**
   (`random(0, min(cap, base * 2^n))`, base 200 ms, cap 2 s). This absorbs blips (a 503, a connection reset) in
   seconds, without a trip through the queue. Jitter prevents many concurrent workers from retrying in lockstep
   against a downstream that is trying to recover.
2. **Via SQS**, per message: if the invocation still fails, the item is reported as failed, becomes visible again
   after the visibility timeout, and is retried up to `maxReceiveCount` times (default 5; AWS suggests at least 5
   for Lambda sources so transient throttling does not dead-letter messages).

Only *transient* downstream errors are retried in-process (network errors, 408/425/429, 5xx). A 4xx (other than
those) fails fast.

**Known cost:** a permanently failing message (e.g. a 422) still consumes its `maxReceiveCount` receives before
reaching the DLQ, which is wasteful. Sending it straight to the DLQ would need `sqs:SendMessage` on the DLQ for the
processor and a rule for "permanent". Left out to keep the IAM surface small; easy to add if permanent failures are
common for your downstream.

---

## ADR-006 DLQ + reconcile/redrive instead of infinite retries

**Decision.** After `maxReceiveCount` receives, SQS moves the message to a DLQ (retention 14 days, longer than the
source queue because the retention clock runs from the *original* enqueue time). Alarm on `DLQ depth >= 1`.
Recovery is a deliberate operator action using `scripts/reconcile.ts`:

1. `inspect`: classify each dead-lettered message against the idempotency table:
   `already_completed` (the event *was* applied; the failure happened later, or it is a duplicate), `pending`,
   `unparseable`.
2. `purge`: delete only `already_completed` ones.
3. `redrive`: SQS-native `StartMessageMoveTask` back to the source queue at a bounded rate.

**Why not retry forever?** Unbounded retries hide poison messages, burn money and block capacity; they also turn a
downstream outage into a thundering herd the moment it recovers. A DLQ makes failure visible, bounded and
inspectable, and redrive makes recovery explicit and rate-limited.

**Why reconcile and not blind redrive?** Redriving is safe (the processor is idempotent), but classifying first
tells the operator *how much real work is pending* and filters noise, and `unparseable` messages are never
auto-redriven because they would just fail again.

**Trade-offs.** Humans (or automation built on the alarm) are in the loop. Reconcile uses short visibility
timeouts to peek at messages, so while it runs those messages are briefly hidden. It processes up to `--max`
messages per run, not the whole queue.

---

## ADR-007 Partial batch failures

**Decision.** The event source mapping enables `ReportBatchItemFailures` and the handler returns the
`messageId`s that failed.

**Why.** Without it, any thrown error fails the **whole** batch of up to 10 messages: healthy messages are
redelivered, increase their receive counts and can be dead-lettered through no fault of their own. With it, only
failing messages come back. Malformed bodies are reported as item failures too (not thrown out of the handler), so
a bad message cannot take its neighbours down.

**Gotchas handled.** The handler must *never* throw for a per-item problem (an uncaught error would fail the entire
batch), results are mapped by position, and a function-level crash (timeout, OOM) still retries the whole batch,
which is safe only because processing is idempotent. The `Errors` alarm therefore covers crashes while per-message
failures surface through DLQ depth and queue age.

---

## ADR-008 Out-of-order events: version high-water mark

**Decision.** Events carry a per-entity, strictly increasing `version`. The processor stores the highest applied
version per entity (`ENT#<entityId>`). An event with `version <= highWater` is **stale**: recorded as completed and
skipped. The mark is advanced (monotonically, conditional update) after a successful downstream call and before
the idempotency record is completed.

Within one batch, events of the same entity are processed sequentially in ascending version order; different
entities run concurrently.

**What this guarantees.** A late old event never overwrites newer state *once the newer one has been applied*; a
reordered pair inside one batch is applied in the right order.

**What it does not.** The check-then-advance is not atomic across **concurrent** Lambda instances: `v1` and `v2`
of the same entity in different batches processed at the same moment can both pass the check, and their
downstream calls can then race. Closing that gap needs either per-entity serialisation (FIFO message groups, a
lock) or the downstream enforcing versions. The `X-Entity-Version` header exists for the latter. `maximumConcurrency`
narrows but does not remove the window. The high-water mark also expires with the retention TTL.

**Why not claim the version before calling downstream?** It closes the race but makes a failed delivery of `v2`
cause the retry of `v1` to be dropped, and requires tracking which event claimed the mark so that the same event's
retry is not itself dropped. More states, more subtle failure modes; judged not worth it for this scope.

---

## ADR-009 Signature scheme: HMAC-SHA256 over `timestamp.body`

**Decision.** `X-Signature: t=<unix seconds>,v1=<hex>` where `v1 = HMAC_SHA256(secret, "<t>.<raw body>")`,
Stripe-style. Checks: header present and well formed, `|now - t| <= 300 s`, constant-time comparison
(`timingSafeEqual`) against every `v1` and every configured secret.

- The timestamp is inside the signed payload, so an attacker cannot refresh a captured request by editing `t`.
- The tolerance window limits replay of a captured request to 5 minutes; **within** the window a replay would be
  accepted by the receiver, and is then neutralised by the processor's idempotency (same event id).
- Multiple secrets (one per line in the Secrets Manager value) and multiple `v1` entries allow **rotation without
  downtime**: add the new secret, switch the provider, remove the old one.
- Verification runs on the raw body *before* parsing. Rejections return a generic `401`; the precise reason goes
  to logs/metrics only.
- The secret is read from Secrets Manager and cached for 5 minutes per execution environment, so rotation takes
  effect within that window.

**Trade-off.** A real provider has its own scheme (header names, algorithm, encoding). This is a faithful,
common pattern, but adapting to a specific provider means changing `src/shared/signature.ts`, and nothing else.

---

## ADR-010 EMF metrics, structured logs, Pulumi

- **Logs:** one JSON object per line with a correlation id taken from a *well-formed* `x-correlation-id` header or
  the API Gateway request id, propagated through the queue envelope and to the downstream. Queryable with
  CloudWatch Logs Insights without parsing.
- **Metrics:** CloudWatch **Embedded Metric Format**: a metric is a log line with an `_aws` block, so there is no
  `PutMetricData` call (no latency, no extra IAM, no throttling) in the request path. Dimensions are low
  cardinality on purpose (`Service`, and `Reason` for signature rejections). Never put event or entity ids in
  dimensions: every distinct value is a billable metric.
- **IaC:** Pulumi with TypeScript, so the infrastructure uses the same language, types and test runner as the code.
  The program is tested offline with Pulumi's mock engine (see `infra/test`), which pins the properties that matter
  (DLQ wiring, `ReportBatchItemFailures`, timing contract, no wildcard IAM). Mock tests check *what the program
  asks for*, not what AWS does with it.

import { retryWithBackoff, type BackoffOptions } from "../shared/backoff";
import { errorFields, type Logger } from "../shared/logger";
import type { Metrics } from "../shared/metrics";
import type { QueueEnvelope } from "../shared/types";
import { isRetryableDownstreamError, type Downstream } from "./downstream";
import { InProgressError, type IdempotencyStore, type VersionGuard } from "./idempotency";

export type ProcessOutcome = "processed" | "duplicate" | "stale";

export interface ProcessDeps {
  store: IdempotencyStore;
  guard: VersionGuard;
  downstream: Downstream;
  backoff: BackoffOptions & { maxAttempts: number };
  logger: Logger;
  metrics: Metrics;
  now: () => number;
  sleep?: (ms: number) => Promise<void>;
  rng?: () => number;
  /** Lets the handler stop retrying when the Lambda is about to run out of time. */
  canWait?: (delayMs: number) => boolean;
}

/**
 * Handles one queue message. Resolves for outcomes that mean "done, delete the
 * message" and rejects for anything SQS should retry.
 */
export async function processEvent(deps: ProcessDeps, envelope: QueueEnvelope): Promise<ProcessOutcome> {
  const { event, correlationId } = envelope;
  const log = deps.logger.child({ correlationId, eventId: event.id, entityId: event.entityId, version: event.version });

  const begin = await deps.store.begin(event.id, deps.now());
  if (begin.outcome === "completed") {
    log.info("duplicate event skipped");
    deps.metrics.put("DuplicateSkipped", 1);
    return "duplicate";
  }
  if (begin.outcome === "in_progress") {
    log.warn("event is in progress elsewhere; will retry via SQS");
    deps.metrics.put("InProgressConflict", 1);
    throw new InProgressError(event.id);
  }

  const { token } = begin;
  try {
    const highWater = await deps.guard.highWaterMark(event.entityId);
    if (highWater !== undefined && event.version <= highWater) {
      // Out of order: a newer state was already applied. Record it as done so
      // further duplicates are cheap.
      await deps.store.complete(event.id, token, deps.now());
      log.info("stale event skipped", { highWater });
      deps.metrics.put("StaleSkipped", 1);
      return "stale";
    }

    await retryWithBackoff(
      (attempt) => deps.downstream.deliver(event, { correlationId, attempt: attempt + 1 }),
      {
        ...deps.backoff,
        isRetryable: isRetryableDownstreamError,
        ...(deps.canWait && { canWait: deps.canWait }),
        ...(deps.sleep && { sleep: deps.sleep }),
        ...(deps.rng && { rng: deps.rng }),
        onRetry: ({ attempt, delayMs, error }) => {
          log.warn("downstream call failed; backing off", { attempt, delayMs, ...errorFields(error) });
          deps.metrics.put("DownstreamRetry", 1);
        },
      },
    );

    // Order matters: advance the high-water mark before completing the record.
    // If we crash in between, the retry re-delivers (at-least-once) but the
    // mark is already correct; the reverse order could lose it.
    await deps.guard.advance(event.entityId, event.version, deps.now());
    await deps.store.complete(event.id, token, deps.now());
    log.info("event processed");
    deps.metrics.put("Processed", 1);
    return "processed";
  } catch (error) {
    // Free the slot so the SQS retry does not have to wait for lease expiry.
    await deps.store.release(event.id, token).catch((releaseErr: unknown) => {
      log.error("failed to release lease", errorFields(releaseErr));
    });
    throw error;
  }
}

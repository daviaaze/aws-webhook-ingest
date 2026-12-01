/**
 * Idempotency state machine (per event id):
 *
 *   (absent) --begin--> IN_PROGRESS --complete--> COMPLETED --(TTL)--> (absent)
 *                           |  ^
 *                  release  |  | begin, but only if the lease has expired
 *                           v  |  (worker crashed / timed out)
 *                        (absent)
 *
 * - begin() is ONE conditional write: it either acquires the lease or tells
 *   the caller why not. There is no read-then-write race.
 * - IN_PROGRESS carries a lease (lockExpiresAt). A crashed worker cannot block
 *   an event forever: once the lease expires another worker may take over.
 * - COMPLETED records are kept for `retentionSeconds` (DynamoDB TTL) so late
 *   duplicates are recognised and skipped.
 */
export type BeginResult =
  | { outcome: "acquired"; token: string }
  | { outcome: "completed" }
  | { outcome: "in_progress" };

export interface IdempotencyStore {
  begin(key: string, nowMs: number): Promise<BeginResult>;
  /** Mark done. Throws LockLostError if the caller no longer owns the lease. */
  complete(key: string, token: string, nowMs: number): Promise<void>;
  /** Give the lease back after a failure so a retry can start immediately. */
  release(key: string, token: string): Promise<void>;
}

/**
 * Remembers the highest event version applied per entity so stale,
 * out-of-order events can be dropped instead of overwriting newer state.
 */
export interface VersionGuard {
  highWaterMark(entityId: string): Promise<number | undefined>;
  /** Monotonic: never lowers the stored version. */
  advance(entityId: string, version: number, nowMs: number): Promise<void>;
}

export class LockLostError extends Error {
  override readonly name = "LockLostError";
  constructor(key: string) {
    super(`lease for ${key} was lost before completion`);
  }
}

/** Thrown when another worker holds a live lease. The SQS message must be retried later. */
export class InProgressError extends Error {
  override readonly name = "InProgressError";
  constructor(key: string) {
    super(`event ${key} is being processed by another worker`);
  }
}

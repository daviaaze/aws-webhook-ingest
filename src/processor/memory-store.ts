import { randomUUID } from "node:crypto";
import type { BeginResult, IdempotencyStore, VersionGuard } from "./idempotency";
import { LockLostError } from "./idempotency";

interface StoredRecord {
  status: "IN_PROGRESS" | "COMPLETED";
  token?: string;
  lockExpiresAtMs: number;
  expiresAtMs: number;
}

/**
 * In-memory implementation with the same semantics as the DynamoDB one.
 * Used by unit tests and the local demo. JS is single-threaded, so each method
 * is atomic just like a DynamoDB conditional write.
 */
export class InMemoryIdempotencyStore implements IdempotencyStore, VersionGuard {
  private readonly events = new Map<string, StoredRecord>();
  private readonly versions = new Map<string, number>();

  constructor(
    private readonly opts: { leaseMs: number; retentionMs: number },
    private readonly newToken: () => string = randomUUID,
  ) {}

  begin(key: string, nowMs: number): Promise<BeginResult> {
    const rec = this.events.get(key);
    const expired = rec !== undefined && rec.expiresAtMs <= nowMs;
    const leaseExpired = rec?.status === "IN_PROGRESS" && rec.lockExpiresAtMs <= nowMs;
    if (rec && !expired && !leaseExpired) {
      return Promise.resolve(rec.status === "COMPLETED" ? { outcome: "completed" } : { outcome: "in_progress" });
    }
    const token = this.newToken();
    this.events.set(key, {
      status: "IN_PROGRESS",
      token,
      lockExpiresAtMs: nowMs + this.opts.leaseMs,
      expiresAtMs: nowMs + this.opts.retentionMs,
    });
    return Promise.resolve({ outcome: "acquired", token });
  }

  complete(key: string, token: string, nowMs: number): Promise<void> {
    const rec = this.events.get(key);
    if (!rec || rec.token !== token) return Promise.reject(new LockLostError(key));
    this.events.set(key, {
      status: "COMPLETED",
      lockExpiresAtMs: 0,
      expiresAtMs: nowMs + this.opts.retentionMs,
    });
    return Promise.resolve();
  }

  release(key: string, token: string): Promise<void> {
    if (this.events.get(key)?.token === token) this.events.delete(key);
    return Promise.resolve();
  }

  highWaterMark(entityId: string): Promise<number | undefined> {
    return Promise.resolve(this.versions.get(entityId));
  }

  advance(entityId: string, version: number): Promise<void> {
    const current = this.versions.get(entityId);
    if (current === undefined || current < version) this.versions.set(entityId, version);
    return Promise.resolve();
  }

  /** Test helper. */
  statusOf(key: string): "IN_PROGRESS" | "COMPLETED" | undefined {
    return this.events.get(key)?.status;
  }
}

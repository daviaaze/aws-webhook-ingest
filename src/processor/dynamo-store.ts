import { ConditionalCheckFailedException } from "@aws-sdk/client-dynamodb";
import type { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { DeleteCommand, GetCommand, PutCommand, UpdateCommand } from "@aws-sdk/lib-dynamodb";
import { randomUUID } from "node:crypto";
import type { BeginResult, IdempotencyStore, VersionGuard } from "./idempotency";
import { LockLostError } from "./idempotency";

/**
 * Single-table layout (partition key `pk`, TTL attribute `expiresAt` in epoch SECONDS):
 *   pk = EVT#<eventId>   status, lockToken, lockExpiresAt (ms), expiresAt
 *   pk = ENT#<entityId>  version (high-water mark), expiresAt
 */
export interface DynamoStoreOptions {
  tableName: string;
  /** How long an IN_PROGRESS lease is honoured. Must exceed the processor Lambda timeout. */
  leaseMs: number;
  /** How long COMPLETED records (and entity high-water marks) are kept. */
  retentionSeconds: number;
  newToken?: () => string;
}

const evtKey = (id: string): string => `EVT#${id}`;
const entKey = (id: string): string => `ENT#${id}`;
const toSeconds = (ms: number): number => Math.floor(ms / 1000);

export class DynamoIdempotencyStore implements IdempotencyStore, VersionGuard {
  private readonly newToken: () => string;

  constructor(
    private readonly doc: DynamoDBDocumentClient,
    private readonly opts: DynamoStoreOptions,
  ) {
    this.newToken = opts.newToken ?? randomUUID;
  }

  async begin(key: string, nowMs: number): Promise<BeginResult> {
    const token = this.newToken();
    try {
      await this.doc.send(
        new PutCommand({
          TableName: this.opts.tableName,
          Item: {
            pk: evtKey(key),
            status: "IN_PROGRESS",
            lockToken: token,
            lockExpiresAt: nowMs + this.opts.leaseMs,
            expiresAt: toSeconds(nowMs) + this.opts.retentionSeconds,
            startedAt: new Date(nowMs).toISOString(),
          },
          // Take the slot if: nothing there, OR DynamoDB has not yet deleted an
          // expired record (TTL deletion can lag by hours), OR the previous
          // worker's lease ran out.
          ConditionExpression:
            "attribute_not_exists(pk) OR expiresAt <= :nowSec OR (#status = :inProgress AND lockExpiresAt <= :nowMs)",
          ExpressionAttributeNames: { "#status": "status" },
          ExpressionAttributeValues: { ":nowSec": toSeconds(nowMs), ":nowMs": nowMs, ":inProgress": "IN_PROGRESS" },
        }),
      );
      return { outcome: "acquired", token };
    } catch (err) {
      if (!(err instanceof ConditionalCheckFailedException)) throw err;
    }

    const existing = await this.doc.send(
      new GetCommand({ TableName: this.opts.tableName, Key: { pk: evtKey(key) }, ConsistentRead: true }),
    );
    // Record vanished between the failed put and the read (release or TTL):
    // report in_progress so SQS redelivers; the next attempt will acquire it.
    return existing.Item?.status === "COMPLETED" ? { outcome: "completed" } : { outcome: "in_progress" };
  }

  async complete(key: string, token: string, nowMs: number): Promise<void> {
    try {
      await this.doc.send(
        new UpdateCommand({
          TableName: this.opts.tableName,
          Key: { pk: evtKey(key) },
          UpdateExpression:
            "SET #status = :completed, expiresAt = :exp, completedAt = :at REMOVE lockToken, lockExpiresAt",
          ConditionExpression: "lockToken = :token",
          ExpressionAttributeNames: { "#status": "status" },
          ExpressionAttributeValues: {
            ":completed": "COMPLETED",
            ":exp": toSeconds(nowMs) + this.opts.retentionSeconds,
            ":at": new Date(nowMs).toISOString(),
            ":token": token,
          },
        }),
      );
    } catch (err) {
      if (err instanceof ConditionalCheckFailedException) throw new LockLostError(key);
      throw err;
    }
  }

  async release(key: string, token: string): Promise<void> {
    try {
      await this.doc.send(
        new DeleteCommand({
          TableName: this.opts.tableName,
          Key: { pk: evtKey(key) },
          ConditionExpression: "lockToken = :token",
          ExpressionAttributeValues: { ":token": token },
        }),
      );
    } catch (err) {
      // Lease already lost or record gone: nothing to release.
      if (!(err instanceof ConditionalCheckFailedException)) throw err;
    }
  }

  async highWaterMark(entityId: string): Promise<number | undefined> {
    const res = await this.doc.send(
      new GetCommand({ TableName: this.opts.tableName, Key: { pk: entKey(entityId) }, ConsistentRead: true }),
    );
    const v: unknown = res.Item?.version;
    return typeof v === "number" ? v : undefined;
  }

  async advance(entityId: string, version: number, nowMs: number): Promise<void> {
    try {
      await this.doc.send(
        new UpdateCommand({
          TableName: this.opts.tableName,
          Key: { pk: entKey(entityId) },
          UpdateExpression: "SET version = :v, expiresAt = :exp",
          ConditionExpression: "attribute_not_exists(pk) OR version < :v",
          ExpressionAttributeValues: { ":v": version, ":exp": toSeconds(nowMs) + this.opts.retentionSeconds },
        }),
      );
    } catch (err) {
      // A newer version was recorded concurrently: monotonic, so nothing to do.
      if (!(err instanceof ConditionalCheckFailedException)) throw err;
    }
  }
}

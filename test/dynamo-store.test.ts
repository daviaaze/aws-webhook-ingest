import { ConditionalCheckFailedException, DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DeleteCommand, DynamoDBDocumentClient, GetCommand, PutCommand, UpdateCommand } from "@aws-sdk/lib-dynamodb";
import { mockClient } from "aws-sdk-client-mock";
import { beforeEach, describe, expect, it } from "vitest";
import { DynamoIdempotencyStore } from "../src/processor/dynamo-store";
import { LockLostError } from "../src/processor/idempotency";

const ddb = mockClient(DynamoDBDocumentClient);
const conflict = () => new ConditionalCheckFailedException({ message: "conditional check failed", $metadata: {} });

const store = new DynamoIdempotencyStore(DynamoDBDocumentClient.from(new DynamoDBClient({ region: "us-east-1" })), {
  tableName: "tbl",
  leaseMs: 45_000,
  retentionSeconds: 3600,
  newToken: () => "tok",
});

const NOW = 1_700_000_000_000;

describe("DynamoIdempotencyStore", () => {
  beforeEach(() => ddb.reset());

  describe("begin", () => {
    it("acquires with ONE conditional put (no read-then-write)", async () => {
      ddb.on(PutCommand).resolves({});
      expect(await store.begin("e1", NOW)).toEqual({ outcome: "acquired", token: "tok" });

      expect(ddb.commandCalls(PutCommand)).toHaveLength(1);
      expect(ddb.commandCalls(GetCommand)).toHaveLength(0);
      const input = ddb.commandCalls(PutCommand)[0]?.args[0].input;
      expect(input?.Item).toMatchObject({
        pk: "EVT#e1",
        status: "IN_PROGRESS",
        lockToken: "tok",
        lockExpiresAt: NOW + 45_000,
        expiresAt: NOW / 1000 + 3600,
      });
      // The condition is what makes it safe: free slot, expired TTL record or expired lease.
      expect(input?.ConditionExpression).toContain("attribute_not_exists(pk)");
      expect(input?.ConditionExpression).toContain("expiresAt <= :nowSec");
      expect(input?.ConditionExpression).toContain("lockExpiresAt <= :nowMs");
    });

    it.each([
      ["COMPLETED", { outcome: "completed" }],
      ["IN_PROGRESS", { outcome: "in_progress" }],
    ])("reports %s when the conditional put loses", async (status, expected) => {
      ddb.on(PutCommand).rejects(conflict());
      ddb.on(GetCommand).resolves({ Item: { pk: "EVT#e1", status } });
      expect(await store.begin("e1", NOW)).toEqual(expected);
      expect(ddb.commandCalls(GetCommand)[0]?.args[0].input.ConsistentRead).toBe(true);
    });

    it("reports in_progress (retry later) if the record vanished between put and get", async () => {
      ddb.on(PutCommand).rejects(conflict());
      ddb.on(GetCommand).resolves({});
      expect(await store.begin("e1", NOW)).toEqual({ outcome: "in_progress" });
    });

    it("does not swallow unrelated errors (throttling, permissions...)", async () => {
      ddb.on(PutCommand).rejects(new Error("ProvisionedThroughputExceeded"));
      await expect(store.begin("e1", NOW)).rejects.toThrow("ProvisionedThroughputExceeded");
    });
  });

  describe("complete", () => {
    it("updates only if the caller still holds the lock token", async () => {
      ddb.on(UpdateCommand).resolves({});
      await store.complete("e1", "tok", NOW);
      const input = ddb.commandCalls(UpdateCommand)[0]?.args[0].input;
      expect(input?.ConditionExpression).toBe("lockToken = :token");
      expect(input?.ExpressionAttributeValues).toMatchObject({ ":token": "tok", ":completed": "COMPLETED" });
    });

    it("maps a failed condition to LockLostError", async () => {
      ddb.on(UpdateCommand).rejects(conflict());
      await expect(store.complete("e1", "tok", NOW)).rejects.toBeInstanceOf(LockLostError);
    });
  });

  describe("release", () => {
    it("deletes conditionally on the token", async () => {
      ddb.on(DeleteCommand).resolves({});
      await store.release("e1", "tok");
      expect(ddb.commandCalls(DeleteCommand)[0]?.args[0].input.ConditionExpression).toBe("lockToken = :token");
    });
    it("ignores a lost lease but surfaces other errors", async () => {
      ddb.on(DeleteCommand).rejectsOnce(conflict()).rejects(new Error("network"));
      await expect(store.release("e1", "tok")).resolves.toBeUndefined();
      await expect(store.release("e1", "tok")).rejects.toThrow("network");
    });
  });

  describe("version guard", () => {
    it("reads the high-water mark", async () => {
      ddb.on(GetCommand).resolvesOnce({ Item: { version: 7 } }).resolves({});
      expect(await store.highWaterMark("ent")).toBe(7);
      expect(await store.highWaterMark("ent")).toBeUndefined();
      expect(ddb.commandCalls(GetCommand)[0]?.args[0].input.Key).toEqual({ pk: "ENT#ent" });
    });
    it("advance is monotonic and tolerates losing the race", async () => {
      ddb.on(UpdateCommand).rejects(conflict());
      await expect(store.advance("ent", 3, NOW)).resolves.toBeUndefined();
      expect(ddb.commandCalls(UpdateCommand)[0]?.args[0].input.ConditionExpression).toBe(
        "attribute_not_exists(pk) OR version < :v",
      );
    });
  });
});

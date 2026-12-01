import { DynamoDBDocumentClient, GetCommand } from "@aws-sdk/lib-dynamodb";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import {
  DeleteMessageCommand,
  GetQueueAttributesCommand,
  ReceiveMessageCommand,
  SQSClient,
  StartMessageMoveTaskCommand,
} from "@aws-sdk/client-sqs";
import { mockClient } from "aws-sdk-client-mock";
import { beforeEach, describe, expect, it } from "vitest";
import { reconcileDlq, startRedrive } from "../src/ops/reconcile";
import { makeEnvelope } from "./helpers";

const sqsMock = mockClient(SQSClient);
const ddbMock = mockClient(DynamoDBDocumentClient);
const sqs = new SQSClient({ region: "us-east-1" });
const doc = DynamoDBDocumentClient.from(new DynamoDBClient({ region: "us-east-1" }));
const deps = { sqs, doc, tableName: "tbl", dlqUrl: "https://sqs/dlq", now: () => 100_000 };

const msg = (id: string, body: string) => ({
  MessageId: id,
  ReceiptHandle: `rh-${id}`,
  Body: body,
  Attributes: { ApproximateReceiveCount: "5", SentTimestamp: "40000" } as Record<string, string>,
});

beforeEach(() => {
  sqsMock.reset();
  ddbMock.reset();
});

describe("reconcileDlq", () => {
  function arrange() {
    sqsMock
      .on(ReceiveMessageCommand)
      .resolvesOnce({
        Messages: [
          msg("m1", JSON.stringify(makeEnvelope({ id: "done" }))),
          msg("m2", JSON.stringify(makeEnvelope({ id: "todo", version: 7 }))),
          msg("m3", "garbage"),
        ],
      })
      .resolves({ Messages: [] });
    sqsMock.on(DeleteMessageCommand).resolves({});
    ddbMock.on(GetCommand, { Key: { pk: "EVT#done" } }).resolves({ Item: { status: "COMPLETED" } });
    ddbMock.on(GetCommand, { Key: { pk: "EVT#todo" } }).resolves({});
  }

  it("classifies dead-lettered messages against the idempotency table (read-only by default)", async () => {
    arrange();
    const report = await reconcileDlq(deps, { maxMessages: 50, purgeCompleted: false });
    expect(report.counts).toEqual({ already_completed: 1, pending: 1, unparseable: 1 });
    expect(report.items.find((i) => i.messageId === "m2")).toMatchObject({
      classification: "pending",
      eventId: "todo",
      version: 7,
      receiveCount: 5,
      ageSeconds: 60,
    });
    expect(sqsMock.commandCalls(DeleteMessageCommand)).toHaveLength(0);
    expect(report.deleted).toBe(0);
  });

  it("with purge, deletes ONLY messages whose event was already applied", async () => {
    arrange();
    const report = await reconcileDlq(deps, { maxMessages: 50, purgeCompleted: true });
    const deletes = sqsMock.commandCalls(DeleteMessageCommand);
    expect(deletes).toHaveLength(1);
    expect(deletes[0]?.args[0].input.ReceiptHandle).toBe("rh-m1");
    expect(report.deleted).toBe(1);
  });

  it("respects maxMessages", async () => {
    sqsMock.on(ReceiveMessageCommand).resolvesOnce({ Messages: [msg("m1", "x")] }).resolvesOnce({ Messages: [msg("m2", "x")] });
    const report = await reconcileDlq(deps, { maxMessages: 1, purgeCompleted: false });
    expect(report.items).toHaveLength(1);
    expect(sqsMock.commandCalls(ReceiveMessageCommand)[0]?.args[0].input.MaxNumberOfMessages).toBe(1);
  });
});

describe("startRedrive", () => {
  it("starts a native message move task from the DLQ at a bounded rate", async () => {
    sqsMock.on(GetQueueAttributesCommand).resolves({ Attributes: { QueueArn: "arn:aws:sqs:us-east-1:1:dlq" } });
    sqsMock.on(StartMessageMoveTaskCommand).resolves({ TaskHandle: "task-1" });
    const res = await startRedrive(sqs, { dlqUrl: "https://sqs/dlq", maxMessagesPerSecond: 5 });
    expect(res).toEqual({ taskHandle: "task-1" });
    expect(sqsMock.commandCalls(StartMessageMoveTaskCommand)[0]?.args[0].input).toEqual({
      SourceArn: "arn:aws:sqs:us-east-1:1:dlq",
      MaxNumberOfMessagesPerSecond: 5,
    });
  });
});

import type { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { GetCommand } from "@aws-sdk/lib-dynamodb";
import {
  DeleteMessageCommand,
  GetQueueAttributesCommand,
  ReceiveMessageCommand,
  StartMessageMoveTaskCommand,
  type Message,
  type SQSClient,
} from "@aws-sdk/client-sqs";
import { parseEnvelope } from "../shared/types";

/**
 * DLQ operations. Kept as a library so the logic is unit-tested; scripts/reconcile.ts is a thin CLI.
 *
 * reconcile = compare each dead-lettered message with the idempotency table:
 *   already_completed  the event WAS applied (e.g. the failure happened after
 *                      the downstream call, or a duplicate was dead-lettered);
 *                      redriving would only produce a "duplicate skipped" no-op,
 *                      so it can be deleted safely.
 *   pending            not applied: candidate for redrive.
 *   unparseable        not a valid envelope: needs a human, never auto-redriven.
 */
export type DlqClassification = "already_completed" | "pending" | "unparseable";

export interface DlqItem {
  messageId: string;
  classification: DlqClassification;
  eventId?: string;
  entityId?: string;
  version?: number;
  receiveCount: number;
  ageSeconds: number | undefined;
  deleted: boolean;
}

export interface ReconcileReport {
  items: DlqItem[];
  counts: Record<DlqClassification, number>;
  deleted: number;
}

export interface ReconcileDeps {
  sqs: Pick<SQSClient, "send">;
  doc: Pick<DynamoDBDocumentClient, "send">;
  tableName: string;
  dlqUrl: string;
  now: () => number;
}

export interface ReconcileOptions {
  maxMessages: number;
  /** Delete messages classified as already_completed. Off by default (read-only). */
  purgeCompleted: boolean;
}

/** Hides each inspected message from other consumers for this long. */
const INSPECT_VISIBILITY_SECONDS = 30;

export async function reconcileDlq(deps: ReconcileDeps, opts: ReconcileOptions): Promise<ReconcileReport> {
  const items: DlqItem[] = [];
  const seen = new Set<string>();

  while (items.length < opts.maxMessages) {
    const res = await deps.sqs.send(
      new ReceiveMessageCommand({
        QueueUrl: deps.dlqUrl,
        MaxNumberOfMessages: Math.min(10, opts.maxMessages - items.length),
        VisibilityTimeout: INSPECT_VISIBILITY_SECONDS,
        WaitTimeSeconds: 1,
        MessageSystemAttributeNames: ["ApproximateReceiveCount", "SentTimestamp"],
      }),
    );
    const messages = (res.Messages ?? []).filter((m) => m.MessageId && !seen.has(m.MessageId));
    if (messages.length === 0) break;
    for (const message of messages) {
      seen.add(message.MessageId as string);
      items.push(await classify(deps, message, opts.purgeCompleted));
    }
  }

  const counts: Record<DlqClassification, number> = { already_completed: 0, pending: 0, unparseable: 0 };
  for (const item of items) counts[item.classification]++;
  return { items, counts, deleted: items.filter((i) => i.deleted).length };
}

async function classify(deps: ReconcileDeps, message: Message, purge: boolean): Promise<DlqItem> {
  const sentAt = Number(message.Attributes?.SentTimestamp);
  const base = {
    messageId: message.MessageId ?? "",
    receiveCount: Number(message.Attributes?.ApproximateReceiveCount ?? 0),
    ageSeconds: Number.isFinite(sentAt) ? Math.round((deps.now() - sentAt) / 1000) : undefined,
  };

  let envelope;
  try {
    envelope = parseEnvelope(message.Body ?? "");
  } catch {
    return { ...base, classification: "unparseable", deleted: false };
  }
  const { event } = envelope;

  const record = await deps.doc.send(
    new GetCommand({ TableName: deps.tableName, Key: { pk: `EVT#${event.id}` }, ConsistentRead: true }),
  );
  const completed = record.Item?.status === "COMPLETED";

  let deleted = false;
  if (completed && purge && message.ReceiptHandle) {
    await deps.sqs.send(new DeleteMessageCommand({ QueueUrl: deps.dlqUrl, ReceiptHandle: message.ReceiptHandle }));
    deleted = true;
  }
  return {
    ...base,
    classification: completed ? "already_completed" : "pending",
    eventId: event.id,
    entityId: event.entityId,
    version: event.version,
    deleted,
  };
}

/**
 * Uses SQS's native DLQ redrive (StartMessageMoveTask): messages go back to
 * their original source queue at a bounded rate, so a redrive cannot flood a
 * downstream that has just recovered. Safe to repeat: the processor is idempotent.
 */
export async function startRedrive(
  sqs: Pick<SQSClient, "send">,
  params: { dlqUrl: string; maxMessagesPerSecond: number },
): Promise<{ taskHandle: string | undefined }> {
  const attrs = await sqs.send(new GetQueueAttributesCommand({ QueueUrl: params.dlqUrl, AttributeNames: ["QueueArn"] }));
  const dlqArn = attrs.Attributes?.QueueArn;
  if (!dlqArn) throw new Error("could not resolve DLQ ARN");
  const res = await sqs.send(
    new StartMessageMoveTaskCommand({ SourceArn: dlqArn, MaxNumberOfMessagesPerSecond: params.maxMessagesPerSecond }),
  );
  return { taskHandle: res.TaskHandle };
}

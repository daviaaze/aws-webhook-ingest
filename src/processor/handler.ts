import type { Context, SQSBatchResponse, SQSEvent } from "aws-lambda";
import { errorFields } from "../shared/logger";
import { parseEnvelope, type QueueEnvelope } from "../shared/types";
import { toBatchResponse } from "./batch";
import { processEvent, type ProcessDeps } from "./process-event";

/** Time kept in reserve so the handler can still return its batch response. */
const SAFETY_MARGIN_MS = 2_000;

interface Item {
  index: number;
  messageId: string;
  receiveCount: string;
  envelope: QueueEnvelope;
}

export function createProcessorHandler(deps: Omit<ProcessDeps, "canWait"> & { downstreamTimeoutMs: number }) {
  return async (event: SQSEvent, context: Pick<Context, "getRemainingTimeInMillis">): Promise<SQSBatchResponse> => {
    const results: PromiseSettledResult<void>[] = new Array<PromiseSettledResult<void>>(event.Records.length);
    const groups = new Map<string, Item[]>();

    event.Records.forEach((record, index) => {
      try {
        const envelope = parseEnvelope(record.body);
        const group = groups.get(envelope.event.entityId) ?? [];
        group.push({ index, messageId: record.messageId, receiveCount: record.attributes.ApproximateReceiveCount, envelope });
        groups.set(envelope.event.entityId, group);
      } catch (reason) {
        // A malformed message becomes an item failure and, after maxReceiveCount,
        // lands in the DLQ for a human. It never fails its healthy neighbours.
        results[index] = { status: "rejected", reason };
      }
    });

    const run = async (item: Item): Promise<void> => {
      try {
        await processEvent(
          {
            ...deps,
            logger: deps.logger.child({ messageId: item.messageId, receiveCount: item.receiveCount }),
            canWait: (delayMs) =>
              context.getRemainingTimeInMillis() > delayMs + deps.downstreamTimeoutMs + SAFETY_MARGIN_MS,
          },
          item.envelope,
        );
        results[item.index] = { status: "fulfilled", value: undefined };
      } catch (reason) {
        results[item.index] = { status: "rejected", reason };
      }
    };

    // Different entities run concurrently. Events of the SAME entity inside one
    // batch run one after another in ascending version order, so a reordered pair
    // (v2 before v1) cannot race past the stale-event check within the batch.
    await Promise.all(
      [...groups.values()].map(async (items) => {
        items.sort((a, b) => a.envelope.event.version - b.envelope.event.version);
        for (const item of items) await run(item);
      }),
    );

    results.forEach((result, i) => {
      if (result.status === "rejected") {
        deps.logger.error("record failed; reporting as batch item failure", {
          messageId: event.Records[i]?.messageId,
          ...errorFields(result.reason),
        });
        deps.metrics.put("RecordFailed", 1);
      }
    });
    return toBatchResponse(event.Records, results);
  };
}

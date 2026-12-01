import type { Context, SQSBatchResponse, SQSEvent, SQSRecord } from "aws-lambda";
import { errorFields } from "../shared/logger";
import { parseEnvelope } from "../shared/types";
import { toBatchResponse } from "./batch";
import { processEvent, type ProcessDeps } from "./process-event";

/** Time kept in reserve so the handler can still return its batch response. */
const SAFETY_MARGIN_MS = 2_000;

export function createProcessorHandler(deps: Omit<ProcessDeps, "canWait"> & { downstreamTimeoutMs: number }) {
  return async (event: SQSEvent, context: Pick<Context, "getRemainingTimeInMillis">): Promise<SQSBatchResponse> => {
    const handleRecord = async (record: SQSRecord): Promise<void> => {
      // Never throw before this point for a bad body: malformed messages become
      // an item failure and, after maxReceiveCount, land in the DLQ for a human.
      const envelope = parseEnvelope(record.body);
      await processEvent(
        {
          ...deps,
          logger: deps.logger.child({ messageId: record.messageId, receiveCount: record.attributes.ApproximateReceiveCount }),
          canWait: (delayMs) =>
            context.getRemainingTimeInMillis() > delayMs + deps.downstreamTimeoutMs + SAFETY_MARGIN_MS,
        },
        envelope,
      );
    };

    const results = await Promise.allSettled(event.Records.map(handleRecord));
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

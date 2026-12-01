import type { SQSBatchResponse, SQSRecord } from "aws-lambda";

/**
 * Maps per-record outcomes to an SQS partial-batch response.
 * With ReportBatchItemFailures enabled on the event source mapping, SQS deletes
 * every message NOT listed here and makes the listed ones visible again, so one
 * poison message no longer forces its 9 healthy neighbours to be reprocessed.
 */
export function toBatchResponse(
  records: readonly Pick<SQSRecord, "messageId">[],
  results: readonly PromiseSettledResult<unknown>[],
): SQSBatchResponse {
  const batchItemFailures: SQSBatchResponse["batchItemFailures"] = [];
  records.forEach((record, i) => {
    if (results[i]?.status !== "fulfilled") batchItemFailures.push({ itemIdentifier: record.messageId });
  });
  return { batchItemFailures };
}

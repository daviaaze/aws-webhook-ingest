import type { SQSBatchResponse, SQSRecord } from "aws-lambda";

interface SimMessage {
  messageId: string;
  body: string;
  receiveCount: number;
}

/**
 * Tiny SQS-standard lookalike for the local demo: at-least-once delivery,
 * partial batch failures, maxReceiveCount -> DLQ, and manual redrive.
 * No visibility timeout: a "receive" hands the batch to the consumer and
 * `settle` applies its response synchronously.
 */
export class SimQueue {
  private ready: SimMessage[] = [];
  readonly dlq: SimMessage[] = [];
  private seq = 0;

  constructor(private readonly maxReceiveCount: number) {}

  send(body: string): string {
    const messageId = `msg-${++this.seq}`;
    this.ready.push({ messageId, body, receiveCount: 0 });
    return messageId;
  }

  get depth(): number {
    return this.ready.length;
  }

  /** Take up to `max` messages, like a Lambda event source mapping batch. */
  receive(max: number): { records: SQSRecord[]; taken: SimMessage[] } {
    const taken = this.ready.splice(0, max);
    for (const m of taken) m.receiveCount++;
    return { taken, records: taken.map(toRecord) };
  }

  /** Apply a consumer's partial-batch response. Returns ids moved to the DLQ. */
  settle(taken: SimMessage[], response: SQSBatchResponse): string[] {
    const failed = new Set(response.batchItemFailures.map((f) => f.itemIdentifier));
    const dead: string[] = [];
    for (const m of taken) {
      if (!failed.has(m.messageId)) continue; // success: deleted
      if (m.receiveCount >= this.maxReceiveCount) {
        this.dlq.push(m);
        dead.push(m.messageId);
      } else {
        this.ready.push(m); // becomes visible again
      }
    }
    return dead;
  }

  /** SQS is at-least-once: occasionally a message that was already processed comes back. */
  redeliverCopy(messageId: string, body: string): void {
    this.ready.push({ messageId, body, receiveCount: 1 });
  }

  redriveAll(): number {
    const n = this.dlq.length;
    for (const m of this.dlq.splice(0)) this.ready.push({ ...m, receiveCount: 0 });
    return n;
  }
}

function toRecord(m: SimMessage): SQSRecord {
  return {
    messageId: m.messageId,
    receiptHandle: `rh-${m.messageId}`,
    body: m.body,
    attributes: {
      ApproximateReceiveCount: String(m.receiveCount),
      SentTimestamp: "0",
      SenderId: "sim",
      ApproximateFirstReceiveTimestamp: "0",
    },
    messageAttributes: {},
    md5OfBody: "",
    eventSource: "aws:sqs",
    eventSourceARN: "arn:aws:sqs:local:000000000000:sim",
    awsRegion: "local",
  };
}

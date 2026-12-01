import { SendMessageCommand, type SQSClient } from "@aws-sdk/client-sqs";
import type { QueueEnvelope } from "../shared/types";

export function createSqsEnqueue(client: Pick<SQSClient, "send">, queueUrl: string) {
  return async (envelope: QueueEnvelope): Promise<void> => {
    await client.send(
      new SendMessageCommand({
        QueueUrl: queueUrl,
        MessageBody: JSON.stringify(envelope),
        MessageAttributes: {
          correlationId: { DataType: "String", StringValue: envelope.correlationId },
        },
      }),
    );
  };
}

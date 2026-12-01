/**
 * DLQ reconcile / redrive CLI. Needs real AWS credentials and a deployed stack
 * (this repo never deploys anything for you).
 *
 *   pnpm reconcile inspect  --dlq-url <url> --table <name> [--max 100]
 *   pnpm reconcile purge    --dlq-url <url> --table <name> [--max 100]   # deletes already-applied events
 *   pnpm reconcile redrive  --dlq-url <url> [--rate 5] --yes
 *
 * Typical flow after an incident: fix the downstream -> inspect -> purge -> redrive.
 */
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { SQSClient } from "@aws-sdk/client-sqs";
import { parseArgs } from "node:util";
import { reconcileDlq, startRedrive } from "../src/ops/reconcile";

const USAGE = `usage:
  reconcile inspect  --dlq-url <url> --table <name> [--max 100]
  reconcile purge    --dlq-url <url> --table <name> [--max 100]
  reconcile redrive  --dlq-url <url> [--rate 5] --yes`;

async function main(): Promise<void> {
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: {
      "dlq-url": { type: "string" },
      table: { type: "string" },
      max: { type: "string", default: "100" },
      rate: { type: "string", default: "5" },
      yes: { type: "boolean", default: false },
    },
  });
  const command = positionals[0];
  const dlqUrl = values["dlq-url"];
  if (!dlqUrl || !command) {
    console.error(USAGE);
    process.exit(2);
  }
  const sqs = new SQSClient({});

  if (command === "redrive") {
    if (!values.yes) {
      console.error("redrive moves every message in the DLQ back to the main queue; re-run with --yes to confirm");
      process.exit(2);
    }
    const { taskHandle } = await startRedrive(sqs, { dlqUrl, maxMessagesPerSecond: Number(values.rate) });
    console.log(JSON.stringify({ started: true, taskHandle }));
    return;
  }

  if ((command === "inspect" || command === "purge") && values.table) {
    const report = await reconcileDlq(
      { sqs, doc: DynamoDBDocumentClient.from(new DynamoDBClient({})), tableName: values.table, dlqUrl, now: Date.now },
      { maxMessages: Number(values.max), purgeCompleted: command === "purge" },
    );
    console.table(report.items);
    console.log(JSON.stringify({ counts: report.counts, deleted: report.deleted }));
    return;
  }

  console.error(USAGE);
  process.exit(2);
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});

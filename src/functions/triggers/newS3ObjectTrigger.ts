import { SendMessageBatchCommand } from "@aws-sdk/client-sqs";
import type { S3Event } from "aws-lambda";
import { randomUUID } from "crypto";
import { sqsClient } from "../../clients/sqsClient";
import { env } from "../../config/env";
import { chunk } from "../../utils/chunk";

export async function handler(event: S3Event) {
  const queueUrl = env.IMAGE_PROCESSING_QUEUE_URL!;
  const batches = chunk(event.Records, 10);

  for (const recordsBatch of batches) {
    const entries = recordsBatch.map((record) => ({
      Id: randomUUID(),
      MessageBody: JSON.stringify({
        bucket: record.s3.bucket.name,
        key: record.s3.object.key,
      }),
    }));

    await sqsClient.send(
      new SendMessageBatchCommand({
        QueueUrl: queueUrl,
        Entries: entries,
      })
    );
  }
}

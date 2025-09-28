import { PutObjectCommand } from "@aws-sdk/client-s3";
import { UpdateCommand } from "@aws-sdk/lib-dynamodb";
import type { SQSEvent } from "aws-lambda";
import { env } from "process";
import sharp from "sharp";
import { dynamoClient } from "../../clients/dynamoClient";
import { s3Client } from "../../clients/s3Client";
import { extractFileInfo } from "../../utils/extractFileInfo";
import { getS3Object } from "../../utils/getS3Object";
import { getS3ObjectMetadata } from "../../utils/getS3ObjectMetadata";

export async function handler(event: SQSEvent) {
  await Promise.all(
    event.Records.map(async (record) => {
      const { bucket, key } = JSON.parse(record.body);

      const [file, metadata] = await Promise.all([
        getS3Object({ bucket, key }),
        getS3ObjectMetadata({ bucket, key }),
      ]);

      const liveId = metadata.liveid;

      if (!liveId) {
        return;
      }

      const [hdImage, sdImage, placeholderImage] = await Promise.all([
        sharp(file)
          .resize({
            width: 1280,
            height: 720,
            background: "#000",
            fit: "contain",
          })
          .toFormat("webp", { quality: 80 })
          .toBuffer(),
        sharp(file)
          .resize({
            width: 640,
            height: 360,
            background: "#000",
            fit: "contain",
          })
          .toFormat("webp", { quality: 80 })
          .toBuffer(),
        sharp(file)
          .resize({
            width: 124,
            height: 70,
            background: "#000",
            fit: "contain",
          })
          .toFormat("webp", { quality: 80 })
          .blur(5)
          .toBuffer(),
      ]);

      const { fileName } = extractFileInfo(key);

      const hdThumbnailKey = `processed/${fileName}_hd.webp`;
      const sdThumbnailKey = `processed/${fileName}_sd.webp`;
      const placeholderThumbnailKey = `processed/${fileName}_placeholder.webp`;

      const hdPutObject = new PutObjectCommand({
        Bucket: bucket,
        Key: hdThumbnailKey,
        Body: hdImage,
        Metadata: { liveid: liveId },
      });

      const sdPutObject = new PutObjectCommand({
        Bucket: bucket,
        Key: sdThumbnailKey,
        Body: sdImage,
        Metadata: { liveid: liveId },
      });

      const placeholderPutObject = new PutObjectCommand({
        Bucket: bucket,
        Key: placeholderThumbnailKey,
        Body: placeholderImage,
        Metadata: { liveid: liveId },
      });

      const updateCommand = new UpdateCommand({
        TableName: env.LIVES_TABLE,
        Key: {
          id: liveId,
        },
        UpdateExpression:
          "set #hdThumbnailKey = :hdThumbnailKey, #sdThumbnailKey = :sdThumbnailKey, #placeholderThumbnailKey = :placeholderThumbnailKey",
        ExpressionAttributeNames: {
          "#hdThumbnailKey": "hdThumbnailKey",
          "#sdThumbnailKey": "sdThumbnailKey",
          "#placeholderThumbnailKey": "placeholderThumbnailKey",
        },
        ExpressionAttributeValues: {
          ":hdThumbnailKey": hdThumbnailKey,
          ":sdThumbnailKey": sdThumbnailKey,
          ":placeholderThumbnailKey": placeholderThumbnailKey,
        },
      });

      await Promise.all([
        dynamoClient.send(updateCommand),
        s3Client.send(hdPutObject),
        s3Client.send(sdPutObject),
        s3Client.send(placeholderPutObject),
      ]);
    })
  );
}

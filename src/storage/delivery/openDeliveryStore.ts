import {
  DescribeTableCommand,
  DescribeTimeToLiveCommand,
  DynamoDBClient,
} from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import logger from "../../logger.js";
import { DdbDeliveryStore } from "./DdbDeliveryStore.js";

/** Host-owned connection. Tables must be explicitly provisioned; never auto-migrate. */
export async function openDeliveryStore(
  env: Readonly<Record<string, string | undefined>> = process.env,
) {
  const tableName = env.MESSAGE_QUEUE_DELIVERY_TABLE?.trim();
  if (!tableName)
    throw new Error("MESSAGE_QUEUE_DELIVERY_TABLE is required for ddb-v2");
  const endpoint = env.DYNAMODB_ENDPOINT;
  const local =
    endpoint &&
    ["localhost", "127.0.0.1", "[::1]"].includes(new URL(endpoint).hostname);
  const client = new DynamoDBClient({
    region: env.AWS_REGION ?? "us-east-1",
    endpoint,
    ...(local
      ? { credentials: { accessKeyId: "test", secretAccessKey: "test" } }
      : {}),
    maxAttempts: 2,
    requestHandler: { connectionTimeout: 1000, requestTimeout: 2000 },
  });
  const checkReady = async () => {
    const result = await client.send(
      new DescribeTableCommand({ TableName: tableName }),
      { abortSignal: AbortSignal.timeout(1500) },
    );
    const table = result.Table;
    if (
      table?.TableStatus !== "ACTIVE" ||
      table.KeySchema?.find((key) => key.KeyType === "HASH")?.AttributeName !==
        "pk" ||
      table.KeySchema?.find((key) => key.KeyType === "RANGE")?.AttributeName !==
        "sk" ||
      !["pk", "sk"].every((name) =>
        table.AttributeDefinitions?.some(
          (attribute) =>
            attribute.AttributeName === name && attribute.AttributeType === "S",
        ),
      )
    ) {
      throw new Error(
        "Delivery storage table is unavailable or has an incompatible key schema",
      );
    }
  };
  // Advice only: the queue is correct without TTL, but bodies, receipts and
  // deduplication rows are then never removed. Some local stores lack the call.
  const checkTimeToLive = async () => {
    try {
      const { TimeToLiveDescription: ttl } = await client.send(
        new DescribeTimeToLiveCommand({ TableName: tableName }),
        { abortSignal: AbortSignal.timeout(1500) },
      );
      if (ttl?.AttributeName === "ttl" && ttl.TimeToLiveStatus?.startsWith("ENABL"))
        return;
      logger.warn(
        { table: tableName },
        "Time to live is not enabled on attribute 'ttl'; the delivery table will grow without bound",
      );
    } catch (err) {
      logger.debug({ err, table: tableName }, "Could not read time-to-live settings");
    }
  };
  try {
    await checkReady();
    void checkTimeToLive();
    const document = DynamoDBDocumentClient.from(client, {
      marshallOptions: { removeUndefinedValues: true },
    });
    return {
      store: new DdbDeliveryStore({ client: document, tableName }),
      client: document,
      tableName,
      checkReady,
      shutdown: async () => {
        client.destroy();
      },
    };
  } catch (error) {
    client.destroy();
    throw error;
  }
}

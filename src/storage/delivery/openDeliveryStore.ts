import { DescribeTableCommand, DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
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
  try {
    await checkReady();
    return {
      store: new DdbDeliveryStore({
        client: DynamoDBDocumentClient.from(client, {
          marshallOptions: { removeUndefinedValues: true },
        }),
        tableName,
      }),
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

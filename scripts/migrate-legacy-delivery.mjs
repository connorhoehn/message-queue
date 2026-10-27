import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { DdbDeliveryStore } from "../dist/storage/delivery/DdbDeliveryStore.js";
import {
  importLegacy,
  reverseTransfer,
} from "../dist/storage/delivery/migration/legacyTransfer.js";

// Moves queue contents between the legacy store (MESSAGE_QUEUE_TABLE) and the
// ddb-v2 store (MESSAGE_QUEUE_DELIVERY_TABLE). Every broker writing either
// table must be stopped first. Dry-run unless --apply; exit 2 on any refusal,
// verification failure or a writer detected during the run.
const usage = `Usage:
  node scripts/migrate-legacy-delivery.mjs import  [--apply] [--accept-live-attempts] [--queue <name>]...
  node scripts/migrate-legacy-delivery.mjs reverse [--apply] [--accept-delay-loss]    [--queue <name>]...
Environment: MESSAGE_QUEUE_TABLE, MESSAGE_QUEUE_DELIVERY_TABLE, DYNAMODB_ENDPOINT, AWS_REGION`;

const [command, ...rest] = process.argv.slice(2);
const flags = new Set();
const queues = [];
for (let i = 0; i < rest.length; i++) {
  if (rest[i] === "--queue" && rest[i + 1]) queues.push(rest[++i]);
  else flags.add(rest[i]);
}
const known = { import: ["--apply", "--accept-live-attempts"], reverse: ["--apply", "--accept-delay-loss"] };
const legacyTable = process.env.MESSAGE_QUEUE_TABLE?.trim();
const deliveryTable = process.env.MESSAGE_QUEUE_DELIVERY_TABLE?.trim();
if (!known[command] || [...flags].some((flag) => !known[command].includes(flag)) || !legacyTable || !deliveryTable) {
  console.error(usage);
  process.exit(64);
}
if (legacyTable === deliveryTable) {
  console.error("The legacy and v2 tables must differ.");
  process.exit(64);
}

const endpoint = process.env.DYNAMODB_ENDPOINT;
const raw = new DynamoDBClient({
  region: process.env.AWS_REGION ?? "us-east-1",
  endpoint,
  ...(endpoint && ["localhost", "127.0.0.1", "[::1]"].includes(new URL(endpoint).hostname)
    ? { credentials: { accessKeyId: "test", secretAccessKey: "test" } }
    : {}),
});
const client = DynamoDBDocumentClient.from(raw, { marshallOptions: { removeUndefinedValues: true } });
const options = {
  legacy: { client, tableName: legacyTable },
  delivery: { client, tableName: deliveryTable, store: new DdbDeliveryStore({ client, tableName: deliveryTable }) },
  ...(queues.length ? { queues } : {}),
};
try {
  const report = command === "import"
    ? await importLegacy(options, { apply: flags.has("--apply"), acceptLiveAttempts: flags.has("--accept-live-attempts") })
    : await reverseTransfer(options, { apply: flags.has("--apply"), acceptDelayLoss: flags.has("--accept-delay-loss") });
  console.log(JSON.stringify(report, null, 2));
  if (!report.ok) process.exitCode = 2;
} finally {
  raw.destroy();
}

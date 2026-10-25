/** C0 evidence, not an acceptance gate. Exit 2 means a documented defect reproduced. */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { DynamoDBClient, DeleteTableCommand } from "@aws-sdk/client-dynamodb";
import { QueueService } from "../src/services/QueueService.js";
import { DdbMessageStore } from "../src/storage/DdbMessageStore.js";
import { DdbLeaseStore } from "../src/storage/DdbLeaseStore.js";

const endpoint =
  process.env.MQ_CHARACTERIZATION_ENDPOINT ?? "http://127.0.0.1:8000";
const address = new URL(endpoint);
assert(
  address.protocol === "http:" &&
    ["127.0.0.1", "localhost", "[::1]"].includes(address.hostname),
  "Characterization only accepts a loopback HTTP DynamoDB endpoint",
);
assert(
  !address.username && !address.password,
  "Endpoint credentials are not accepted",
);
const tableName = `mq-c0-${randomUUID()}`;
const handles: Array<{
  service: QueueService;
  messages: DdbMessageStore;
  leases: DdbLeaseStore;
}> = [];
const cleanup = new DynamoDBClient({
  endpoint,
  region: "us-east-1",
  maxAttempts: 1,
  credentials: { accessKeyId: "test", secretAccessKey: "test" },
});
let created = false;

async function boot(rejectClaims = false) {
  const messages = new DdbMessageStore({
    endpoint,
    tableName,
    autoCreateTable: true,
  });
  const leases = new DdbLeaseStore({ endpoint, tableName });
  const service = new QueueService({
    messageStore: messages,
    leaseStore: leases,
  });
  const handle = { service, messages, leases };
  handles.push(handle);
  if (!created)
    console.error(JSON.stringify({ allocatedTable: tableName, endpoint }));
  created = true; // Also clean up a table created by a partially failed init.
  await messages.init();
  await leases.init();
  if (rejectClaims) leases.tryClaim = async () => false;
  await service.hydrateFromStore();
  return handle;
}

async function deleteOwnedTable() {
  try {
    await cleanup.send(new DeleteTableCommand({ TableName: tableName }));
  } catch (error) {
    if (!(error instanceof Error) || error.name !== "ResourceNotFoundException")
      throw error;
  }
}

async function run() {
  const first = await boot();
  // Positive control: ordinary sends really reach this table and ACK removes them.
  await first.service.createQueue({ queue_name: "control", configuration: {} });
  await first.service.sendMessage({
    queue_name: "control",
    message_body: "persisted control",
  });
  assert.equal(await first.messages.approximateMessageCount("control"), 1);
  const control = (
    await first.service.receiveMessage({ queue_name: "control" })
  ).messages[0];
  assert(control);
  await first.service.deleteMessage({
    queue_name: "control",
    receipt_handle: control.receipt_handle,
  });
  assert.equal(await first.messages.approximateMessageCount("control"), 0);

  await first.service.createQueue({
    queue_name: "visibility",
    configuration: { visibility_timeout_seconds: 120 },
  });
  await first.service.sendMessage({
    queue_name: "visibility",
    message_body: "must stay leased",
  });
  const initial = (
    await first.service.receiveMessage({ queue_name: "visibility" })
  ).messages[0];
  assert(initial);
  const lease = await first.leases.get("visibility", initial.receipt_handle);
  assert(
    lease && lease.claimedUntilMs > Date.now(),
    "Setup must persist a live lease",
  );
  await first.service.shutdownAll();
  const recovered = await boot();
  const replayed = (
    await recovered.service.receiveMessage({ queue_name: "visibility" })
  ).messages;
  assert(
    lease.claimedUntilMs > Date.now(),
    "Reproducer exceeded its visibility window",
  );

  await recovered.service.createQueue({
    queue_name: "delay",
    configuration: {},
  });
  const delayed = await recovered.service.sendMessage({
    queue_name: "delay",
    message_body: "accepted delay",
    delay_seconds: 120,
  });
  assert(delayed.message_id, "Delayed send must have been accepted");
  const delayedBodies =
    await recovered.messages.approximateMessageCount("delay");

  await recovered.service.createQueue({
    queue_name: "replicas",
    configuration: { visibility_timeout_seconds: 120 },
  });
  await recovered.service.sendMessage({
    queue_name: "replicas",
    message_body: "one current attempt",
  });
  const replica = await boot(); // independent store clients, same table
  const [left, right] = await Promise.all([
    recovered.service.receiveMessage({ queue_name: "replicas" }),
    replica.service.receiveMessage({ queue_name: "replicas" }),
  ]);

  await recovered.service.createQueue({
    queue_name: "refused",
    configuration: {},
  });
  await recovered.service.sendMessage({
    queue_name: "refused",
    message_body: "claim must succeed first",
  });
  const refusing = await boot(true);
  const refused = await refusing.service.receiveMessage({
    queue_name: "refused",
  });
  const observations = {
    replayedBeforeVisibilityDeadline: replayed.some(
      (message) => message.message_id === initial.message_id,
    ),
    acceptedDelayedMessageMissingFromStore: delayedBodies === 0,
    independentClientsDeliveredSameMessage: left.messages.some((a) =>
      right.messages.some((b) => a.message_id === b.message_id),
    ),
    deliveredDespiteRefusedDurableClaim: refused.messages.length > 0,
  };
  const report = {
    phase: "C0 characterization",
    revision: execFileSync("git", ["rev-parse", "HEAD"], {
      encoding: "utf8",
    }).trim(),
    endpoint,
    tableName,
    positiveControlPassed: true,
    observations,
    expectedAfterRepair: Object.fromEntries(
      Object.keys(observations).map((key) => [key, false]),
    ),
    limitations: [
      "Independent QueueService instances, not separate OS processes or HTTP clients",
      "Delay loss measured by absence of a durable body after accepted send; no two-minute wait",
      "Stale ACK, FIFO, group backlog, poison-message and job-attempt reproducers remain separate work",
    ],
  };
  return report;
}

try {
  const report = await run();
  // Emit success/defect evidence only after cleanup succeeds.
  for (const handle of handles) await handle.service.shutdownAll();
  await deleteOwnedTable();
  created = false;
  console.log(JSON.stringify({ ...report, ownedTableDeleted: true }, null, 2));
  process.exitCode = Object.values(report.observations).some(Boolean) ? 2 : 0;
} finally {
  for (const handle of handles) {
    await handle.service.shutdownAll();
    await handle.leases.shutdown();
    await handle.messages.shutdown();
  }
  if (created) await deleteOwnedTable();
  cleanup.destroy();
}

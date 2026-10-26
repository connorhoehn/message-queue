import { randomUUID } from "node:crypto";
import { spawn, type ChildProcess } from "node:child_process";
import { createServer, request as httpRequest, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
} from "@aws-sdk/client-dynamodb";
import {
  SERVICE_AUTH_HEADER,
  signServiceRequest,
} from "@connorhoehn/service-runtime/signing";
import { HttpMessageQueue } from "../../dist/client/index.cjs";

interface ProcessHandle {
  child: ChildProcess;
  exited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
  origin: string;
  client: HttpMessageQueue;
  output: () => string;
}
const live = process.env.MQ_DDB_INTEGRATION === "1" ? describe : describe.skip;
live("transactional delivery through separate signed queue processes", () => {
  const endpoint = process.env.DYNAMODB_ENDPOINT ?? "http://127.0.0.1:8000";
  const tableName = `mq-delivery-http-${randomUUID()}`;
  const secret = `test-${randomUUID()}`;
  const processes: ProcessHandle[] = [];
  let raw: DynamoDBClient;
  let created = false;
  let proxy: Server;
  let unavailable = false;
  let proxyOrigin: string;
  let a: ProcessHandle;
  let b: ProcessHandle;

  async function boot(): Promise<ProcessHandle> {
    const child = spawn(process.execPath, ["dist/server/index.js"], {
      env: {
        PATH: process.env.PATH,
        NODE_ENV: "test",
        LOG_LEVEL: "info",
        HOST: "127.0.0.1",
        PORT: "0",
        MESSAGE_QUEUE_STORE: "ddb-v2",
        MESSAGE_QUEUE_PROFILE: "local-ephemeral",
        MESSAGE_QUEUE_DELIVERY_TABLE: tableName,
        DYNAMODB_ENDPOINT: proxyOrigin,
        AWS_EC2_METADATA_DISABLED: "true",
        SCHEMA_VALIDATION_ENABLED: "false",
        MQ_SERVICE_AUTH_SECRET: secret,
        MQ_SERVICE_AUTH_ALLOWED_SERVICES: "delivery-test",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    const exited = new Promise<{
      code: number | null;
      signal: NodeJS.Signals | null;
    }>((resolve, reject) => {
      child.once("error", reject);
      child.once("exit", (code, signal) => resolve({ code, signal }));
    });
    let output = "";
    let buffer = "";
    const ready = new Promise<string>((resolve, reject) => {
      const timeout = setTimeout(() => {
        child.kill("SIGKILL");
        reject(new Error(`Queue process startup timed out: ${output}`));
      }, 10000);
      const failed = () => {
        clearTimeout(timeout);
        reject(new Error(`Queue process exited before readiness: ${output}`));
      };
      child.once("exit", failed);
      child.stderr!.on("data", (chunk) => {
        output = (output + String(chunk)).slice(-4000);
      });
      child.stdout!.on("data", (chunk) => {
        buffer += String(chunk);
        let end: number;
        while ((end = buffer.indexOf("\n")) >= 0) {
          const line = buffer.slice(0, end);
          buffer = buffer.slice(end + 1);
          output = (output + line).slice(-4000);
          try {
            const entry = JSON.parse(line) as { msg?: string; port?: number };
            if (entry.msg === "Message queue server started" && entry.port) {
              clearTimeout(timeout);
              child.removeListener("exit", failed);
              resolve(`http://127.0.0.1:${entry.port}`);
            }
          } catch {
            /* Other runtime diagnostics are retained in the failure output. */
          }
        }
      });
    });
    try {
      const origin = await ready;
      const handle = {
        child,
        exited,
        origin,
        output: () => output,
        client: new HttpMessageQueue({
          baseUrl: origin,
          secret,
          serviceId: "delivery-test",
          timeoutMs: 8000,
        }),
      };
      processes.push(handle);
      return handle;
    } catch (error) {
      child.kill("SIGKILL");
      await exited;
      throw error;
    }
  }

  async function stop(
    handle: ProcessHandle,
    signal: NodeJS.Signals = "SIGTERM",
  ) {
    if (handle.child.exitCode !== null || handle.child.signalCode !== null)
      return handle.exited;
    handle.child.kill(signal);
    const timeout = setTimeout(() => handle.child.kill("SIGKILL"), 8000);
    try {
      return await handle.exited;
    } finally {
      clearTimeout(timeout);
    }
  }

  async function wire(
    handle: ProcessHandle,
    method: string,
    target: string,
    value?: unknown,
  ) {
    const body = value === undefined ? "" : JSON.stringify(value);
    return fetch(handle.origin + target, {
      method,
      headers: {
        "content-type": "application/json",
        [SERVICE_AUTH_HEADER]: signServiceRequest(
          { method, target, body },
          { serviceId: "delivery-test", secret, audience: "message-queue" },
        ),
      },
      ...(body ? { body } : {}),
      signal: AbortSignal.timeout(8000),
    });
  }

  async function eventualReceive(handle: ProcessHandle, queue: string) {
    const end = Date.now() + 7000;
    do {
      const messages = await handle.client.receive(queue, { waitSeconds: 1 });
      if (messages.length) return messages[0];
    } while (Date.now() < end);
    throw new Error("Expected message did not become eligible");
  }

  beforeAll(async () => {
    const address = new URL(endpoint);
    if (
      address.protocol !== "http:" ||
      !["localhost", "127.0.0.1", "[::1]"].includes(address.hostname) ||
      address.username ||
      address.password
    )
      throw new Error("Only loopback HTTP DynamoDB is allowed");
    raw = new DynamoDBClient({
      endpoint,
      region: "us-east-1",
      maxAttempts: 1,
      credentials: { accessKeyId: "test", secretAccessKey: "test" },
      requestHandler: { connectionTimeout: 1000, requestTimeout: 2000 },
    });
    await raw.send(
      new CreateTableCommand({
        TableName: tableName,
        BillingMode: "PAY_PER_REQUEST",
        KeySchema: [
          { AttributeName: "pk", KeyType: "HASH" },
          { AttributeName: "sk", KeyType: "RANGE" },
        ],
        AttributeDefinitions: [
          { AttributeName: "pk", AttributeType: "S" },
          { AttributeName: "sk", AttributeType: "S" },
        ],
      }),
    );
    created = true;
    proxy = createServer((request, response) => {
      if (unavailable) {
        request.resume();
        response.writeHead(503).end("injected storage outage");
        return;
      }
      const upstream = httpRequest(
        endpoint,
        {
          method: request.method,
          headers: { ...request.headers, host: address.host },
        },
        (result) => {
          response.writeHead(result.statusCode ?? 500, result.headers);
          result.pipe(response);
        },
      );
      upstream.on("error", () => {
        if (!response.headersSent) response.writeHead(503);
        response.end();
      });
      request.on("aborted", () => upstream.destroy());
      request.pipe(upstream);
    });
    await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
    proxyOrigin = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    a = await boot();
    b = await boot();
  }, 25000);

  afterAll(async () => {
    unavailable = false;
    try {
      await Promise.all(processes.map((handle) => stop(handle)));
    } finally {
      if (proxy) {
        proxy.closeAllConnections();
        await new Promise<void>((resolve) => proxy.close(() => resolve()));
      }
      try {
        if (created)
          await raw.send(new DeleteTableCommand({ TableName: tableName }));
      } finally {
        raw?.destroy();
      }
    }
  }, 15000);

  test("one process discovers queues and messages created on another through the unchanged signed API", async () => {
    await a.client.ensureQueue({
      name: "wire",
      fifo: false,
      visibilityTimeoutSeconds: 30,
    });
    expect((await wire(b, "GET", "/api/v1/queues")).status).toBe(200);
    expect(await (await wire(b, "GET", "/api/v1/queues")).json()).toEqual({
      queues: ["wire"],
    });
    const sent = await a.client.send("wire", "cross process", {
      eventName: "example.created",
      schemaVersion: 2,
    });
    expect(await b.client.inspect("wire")).toMatchObject({
      ready: 1,
      inFlight: 0,
      delayed: 0,
      fifo: false,
    });
    const response = await wire(
      b,
      "POST",
      "/api/v1/queues/wire/messages/receive",
      { max_number_of_messages: 1 },
    );
    const body = (await response.json()) as {
      messages: Array<{
        message_id: string;
        receipt_handle: string;
        sent_timestamp: string;
        system_attributes: object;
      }>;
    };
    const message = body.messages[0];
    expect(message.message_id).toBe(sent.message_id);
    expect(message.sent_timestamp).toMatch(/^\d{4}-\d\d-\d\dT/);
    expect(message.system_attributes).toMatchObject({
      EventName: "example.created",
      SchemaVersion: "2",
      ApproximateReceiveCount: "1",
    });
    const rotated = await a.client.extend("wire", message.receipt_handle, 60);
    expect(await b.client.ack("wire", message.receipt_handle)).toBe(false);
    expect(await b.client.ack("wire", rotated.new_receipt_handle!)).toBe(true);
    expect(await a.client.receive("wire")).toEqual([]);
  });

  test("SIGKILL and replacement preserve visibility, attempts and stale receipt fencing", async () => {
    await a.client.ensureQueue({
      name: "crash",
      fifo: false,
      visibilityTimeoutSeconds: 5,
    });
    const sent = await a.client.send("crash", "survive SIGKILL");
    const [first] = await a.client.receive("crash");
    expect(first.message_id).toBe(sent.message_id);
    const claimedAt = Date.now();
    await stop(a, "SIGKILL");
    a = await boot();
    expect(Date.now() - claimedAt).toBeLessThan(4500);
    expect(await a.client.receive("crash")).toEqual([]);
    const next = await eventualReceive(b, "crash");
    expect(next).toMatchObject({
      message_id: first.message_id,
      approximate_receive_count: 2,
    });
    expect(next.receipt_handle).not.toBe(first.receipt_handle);
    expect(await a.client.ack("crash", first.receipt_handle)).toBe(false);
    expect(
      (await a.client.extend("crash", first.receipt_handle, 30)).success,
    ).toBe(false);
    expect(await a.client.ack("crash", next.receipt_handle)).toBe(true);
  }, 15000);

  test("two queue processes never deliver the same live attempt", async () => {
    await a.client.ensureQueue({
      name: "compete",
      fifo: false,
      visibilityTimeoutSeconds: 30,
    });
    const sent = await Promise.all(
      Array.from({ length: 8 }, (_, index) =>
        (index % 2 ? a : b).client.send("compete", `competing-${index}`),
      ),
    );
    const [left, right] = await Promise.all([
      a.client.receive("compete", { max: 10 }),
      b.client.receive("compete", { max: 10 }),
    ]);
    const messages = [...left, ...right];
    expect(messages).toHaveLength(8);
    expect(new Set(messages.map((message) => message.message_id))).toEqual(
      new Set(sent.map((message) => message.message_id)),
    );
    await Promise.all(
      messages.map((message) =>
        b.client.ack("compete", message.receipt_handle),
      ),
    );
  });

  test("accepted delay survives process replacement with no early delivery", async () => {
    await a.client.ensureQueue({
      name: "delay",
      fifo: false,
      visibilityTimeoutSeconds: 30,
    });
    const sent = await a.client.send("delay", "delayed body", {
      delaySeconds: 3,
    });
    await stop(a, "SIGKILL");
    a = await boot();
    expect(await a.client.inspect("delay")).toMatchObject({
      ready: 0,
      delayed: 1,
    });
    expect(await a.client.receive("delay")).toEqual([]);
    const message = await eventualReceive(a, "delay");
    expect(message.message_id).toBe(sent.message_id);
    expect(await b.client.ack("delay", message.receipt_handle)).toBe(true);
  }, 15000);

  test("queue recreation does not authorize a receipt from the old generation", async () => {
    await a.client.ensureQueue({
      name: "generation",
      fifo: false,
      visibilityTimeoutSeconds: 30,
    });
    await a.client.send("generation", "old");
    const [old] = await a.client.receive("generation");
    expect((await wire(b, "DELETE", "/api/v1/queues/generation")).status).toBe(
      200,
    );
    await b.client.ensureQueue({
      name: "generation",
      fifo: false,
      visibilityTimeoutSeconds: 30,
    });
    await b.client.send("generation", "new");
    const [current] = await b.client.receive("generation");
    expect(await a.client.ack("generation", old.receipt_handle)).toBe(false);
    expect(
      (await a.client.extend("generation", old.receipt_handle, 60)).success,
    ).toBe(false);
    expect(await a.client.ack("generation", current.receipt_handle)).toBe(true);
  });

  test("storage outage removes readiness and fails writes without affecting liveness or fabricating success", async () => {
    await a.client.ensureQueue({
      name: "outage",
      fifo: false,
      visibilityTimeoutSeconds: 30,
    });
    unavailable = true;
    try {
      expect((await fetch(a.origin + "/ready")).status).toBe(503);
      expect((await fetch(a.origin + "/health")).status).toBe(200);
      await expect(a.client.send("outage", "must fail")).rejects.toMatchObject({
        status: 500,
      });
      await expect(
        a.client.ensureQueue({
          name: "failed-create",
          fifo: false,
          visibilityTimeoutSeconds: 30,
        }),
      ).rejects.toMatchObject({ status: 500 });
    } finally {
      unavailable = false;
    }
    expect((await fetch(a.origin + "/ready")).status).toBe(200);
    expect(await b.client.receive("outage")).toEqual([]);
    expect(await b.client.inspect("failed-create")).toBeNull();
  }, 20000);

  test("cancelled long poll does not claim a subsequent message", async () => {
    await a.client.ensureQueue({
      name: "cancel",
      fifo: false,
      visibilityTimeoutSeconds: 30,
    });
    const controller = new AbortController();
    const pending = a.client
      .receive("cancel", { waitSeconds: 20, signal: controller.signal })
      .then(
        () => "returned",
        () => "aborted",
      );
    await sleep(150);
    controller.abort();
    expect(await pending).toBe("aborted");
    await sleep(150);
    const sent = await b.client.send("cancel", "after cancellation");
    const received = await eventualReceive(b, "cancel");
    expect(received.message_id).toBe(sent.message_id);
    expect(received.approximate_receive_count).toBe(1);
  });

  test("FIFO order and dedup survive process death while another group can progress", async () => {
    const name = "ordered-http.fifo";
    await a.client.ensureQueue({
      name,
      fifo: true,
      visibilityTimeoutSeconds: 5,
    });
    const options = { groupId: "a", deduplicationId: "head" };
    const sent = await a.client.send(name, "head", options);
    await b.client.send(name, "tail", {
      groupId: "a",
      deduplicationId: "tail",
    });
    await b.client.send(name, "other group", {
      groupId: "b",
      deduplicationId: "other",
    });
    const [head] = await a.client.receive(name);
    expect(head.message_id).toBe(sent.message_id);
    const claimedAt = Date.now();
    await stop(a, "SIGKILL");
    a = await boot();
    expect(Date.now() - claimedAt).toBeLessThan(4500);
    const others = await a.client.receive(name, { max: 10 });
    expect(others.map((m) => m.body)).toEqual(["other group"]);
    expect(await b.client.ack(name, others[0].receipt_handle)).toBe(true);
    const recovered = await eventualReceive(b, name);
    expect(recovered).toMatchObject({
      body: "head",
      approximate_receive_count: 2,
      message_group_id: "a",
    });
    expect(await a.client.ack(name, head.receipt_handle)).toBe(false);
    expect(await b.client.ack(name, recovered.receipt_handle)).toBe(true);
    expect(await a.client.send(name, "head", options)).toEqual(sent);
    const tail = await eventualReceive(a, name);
    expect(tail.body).toBe("tail");
    expect(await b.client.ack(name, tail.receipt_handle)).toBe(true);
    expect(await a.client.receive(name)).toEqual([]);
  }, 15000);

  test("a poison message survives process and storage failure and moves once to its durable DLQ", async () => {
    const name = "poison-http";
    const target = "poison-http-dlq";
    await b.client.ensureQueue({
      name: target,
      fifo: false,
      visibilityTimeoutSeconds: 30,
    });
    await a.client.ensureQueue({
      name,
      fifo: false,
      visibilityTimeoutSeconds: 1,
      redrive: { deadLetterQueue: target, maxReceiveCount: 1 },
    });
    const sent = await a.client.send(name, "poison after restart", {
      eventName: "job.failed",
      schemaVersion: 2,
    });
    const [head] = await a.client.receive(name);
    const deadline = Date.now() + 1020;
    await stop(a, "SIGKILL");
    a = await boot();
    await sleep(Math.max(0, deadline - Date.now()));
    unavailable = true;
    try {
      await expect(a.client.receive(name)).rejects.toMatchObject({
        status: 500,
      });
    } finally {
      unavailable = false;
    }
    expect((await b.client.inspect(name))?.ready).toBe(1);
    expect((await b.client.inspect(target))?.ready).toBe(0);
    const results = await Promise.all([
      a.client.receive(name),
      b.client.receive(name),
    ]);
    expect(results.flat()).toEqual([]);
    const moved = await b.client.receive(target, { max: 10 });
    expect(moved).toHaveLength(1);
    expect(moved[0]).toMatchObject({
      body: "poison after restart",
      approximate_receive_count: 1,
      system_attributes: {
        EventName: "job.failed",
        SchemaVersion: "2",
        DeadLetterSourceMessageId: sent.message_id,
        DeadLetterReceiveCount: "1",
      },
    });
    expect(await a.client.ack(name, head.receipt_handle)).toBe(false);
    expect(await a.client.ack(target, moved[0].receipt_handle)).toBe(true);
    expect(await b.client.receive(target)).toEqual([]);
  }, 15000);

  test("unsupported features fail explicitly and shutdown drains a live long poll within its bound", async () => {
    expect(
      (
        await wire(a, "PUT", "/api/v1/queues/unsupported", {
          configuration: { max_depth: 10 },
        })
      ).status,
    ).toBe(501);
    expect((await wire(a, "POST", "/api/v1/queues/wire/purge")).status).toBe(
      501,
    );
    const pending = a.client
      .receive("wire", { waitSeconds: 20 })
      .catch(() => []);
    await sleep(150);
    const started = Date.now();
    const result = await stop(a);
    expect(result).toEqual({ code: 0, signal: null });
    expect(Date.now() - started).toBeLessThan(4000);
    expect(a.output()).not.toContain("[graceful-shutdown] hook error");
    await pending;
  }, 15000);
});

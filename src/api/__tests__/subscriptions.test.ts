import { jest } from "@jest/globals";
import express from "express";
import request from "supertest";
import { QueueService } from "../../services/QueueService.js";
import { AuthManager } from "../authMiddleware.js";
import { createQueueRoutes } from "../routes.js";
import { QuotaEnforcer } from "../quotaMiddleware.js";
import { errorHandler } from "../errorHandler.js";

// The real middleware must refuse callers before it acquires the storage facade.
describe("durable subscription API boundaries", () => {
  const service = new QueueService();
  const authority = new AuthManager({ enabled: true });
  authority.setQueueACL("secure", {
    allowSend: ["writer"],
    allowReceive: ["reader"],
    allowAdmin: ["admin"],
  });
  const app = express();
  app.use(express.json());
  app.use(
    createQueueRoutes(
      service,
      new QuotaEnforcer({ enabled: false }),
      authority,
    ),
  );
  app.use(errorHandler);
  const acquire = jest.spyOn(service, "subscriptionOperations");
  afterAll(async () => {
    acquire.mockRestore();
    await service.shutdownAll();
  });
  beforeEach(() => acquire.mockClear());

  test.each([
    ["get", "/queues/secure/subscription-history", "reader"],
    ["put", "/queues/secure/subscriptions/g", "reader"],
    ["delete", "/queues/secure/subscriptions/g", "reader"],
    ["get", "/queues/secure/subscriptions/g", "writer"],
    ["post", "/queues/secure/subscriptions/g/members/m/join", "writer"],
    ["post", "/queues/secure/subscriptions/g/members/m/heartbeat", "writer"],
    ["post", "/queues/secure/subscriptions/g/members/m/leave", "writer"],
    ["post", "/queues/secure/subscriptions/g/offset", "writer"],
  ])(
    "%s %s enforces queue permissions before storage",
    async (method, path, key) => {
      const call =
        request(app)[method as "get" | "put" | "post" | "delete"](path);
      expect((await call.set("X-API-Key", key).send({})).status).toBe(403);
      expect(acquire).not.toHaveBeenCalled();
    },
  );
  test.each(["delete", "patch"] as const)(
    "%s receipt mutation requires receive permission before queue access",
    async (method) => {
      const mutation = jest.spyOn(
        service,
        method === "delete" ? "deleteMessage" : "changeMessageVisibility",
      );
      try {
        const call = request(app)[method]("/queues/secure/messages/receipt");
        const response = await call
          .set("X-API-Key", "writer")
          .send({ visibility_timeout: 30 });
        expect(response.status).toBe(403);
        expect(mutation).not.toHaveBeenCalled();
      } finally {
        mutation.mockRestore();
      }
    },
  );
  test("authorized durable API cannot silently use ephemeral storage", async () => {
    const response = await request(app)
      .put("/queues/secure/subscriptions/g")
      .set("X-API-Key", "admin")
      .send({ startPosition: "earliest" });
    expect(response.status).toBe(501);
    expect(response.body.error_code).toBe("UnsupportedOperation");
  });
  test("malformed subscription identities are rejected before acquiring storage", async () => {
    expect(
      (
        await request(app)
          .get("/queues/secure/subscriptions/bad%23id")
          .set("X-API-Key", "reader")
      ).status,
    ).toBe(400);
    expect(acquire).not.toHaveBeenCalled();
  });
  test("a durable handle cannot fall through to default memory delivery", async () => {
    await service.ensureQueue({ queue_name: "ephemeral" });
    await service.sendMessage({
      queue_name: "ephemeral",
      message_body: "retained",
    });
    await expect(
      service.receiveMessage({
        queue_name: "ephemeral",
        subscription: { id: "group", generation: "old" },
      }),
    ).rejects.toMatchObject({ code: "UnsupportedOperation" });
    expect(
      (await service.receiveMessage({ queue_name: "ephemeral" })).messages[0]!
        .body,
    ).toBe("retained");
  });
});

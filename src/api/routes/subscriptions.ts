import type { Router } from "express";
import type { QueueService } from "../../services/QueueService.js";
import type { AuthManager } from "../authMiddleware.js";
import { validateQueueName } from "../validation.js";
import { DeliveryStoreError } from "../../storage/delivery/DeliveryStore.js";
import { subscriptionId } from "../../storage/delivery/subscriptionValidation.js";
import { emitAdminAudit } from "../audit-emit.js";

/** Durable lifetime is an explicit queue-scoped API; legacy groups stay separate. */
export function mountSubscriptionRoutes(
  router: Router,
  service: QueueService,
  auth: AuthManager,
): void {
  router.get(
    "/queues/:queueName/subscription-history",
    auth.requireAdminPermission(),
    async (req, res, next) => {
      try {
        validateQueueName(req.params.queueName);
        const numeric = (value: unknown): number | undefined =>
          value === undefined
            ? undefined
            : typeof value === "string" && /^\d+$/.test(value)
              ? Number(value)
              : NaN;
        if (
          req.query.queueGeneration !== undefined &&
          typeof req.query.queueGeneration !== "string"
        )
          throw new DeliveryStoreError(
            "InvalidParameterValue",
            "queueGeneration must be a string",
          );
        res.json(
          await service
            .subscriptionOperations()
            .inventorySubscriptionHistory(req.params.queueName, {
              cursor: numeric(req.query.cursor),
              maxItems: numeric(req.query.maxItems),
              throughSequence: numeric(req.query.throughSequence),
              queueGeneration: req.query.queueGeneration as string | undefined,
            }),
        );
      } catch (error) {
        next(error);
      }
    },
  );
  const path = "/queues/:queueName/subscriptions/:subscriptionId";
  router.use(path, (req, _res, next) => {
    try {
      validateQueueName(req.params.queueName);
      subscriptionId(req.params.subscriptionId);
      next();
    } catch (error) {
      next(error);
    }
  });
  router.put(path, auth.requireAdminPermission(), async (req, res, next) => {
    try {
      const result = await service
        .subscriptionOperations()
        .ensureSubscription(
          req.params.queueName,
          req.params.subscriptionId,
          req.body?.startPosition,
        );
      if (result.created)
        emitAdminAudit(
          req,
          "subscription.created",
          `queue=${req.params.queueName} subscription=${req.params.subscriptionId}`,
        );
      res.status(result.created ? 201 : 200).json(result);
    } catch (error) {
      next(error);
    }
  });
  router.get(path, auth.requireReceivePermission(), async (req, res, next) => {
    try {
      const subscription = await service
        .subscriptionOperations()
        .getSubscription(req.params.queueName, req.params.subscriptionId);
      if (!subscription) {
        res.status(404).json({ error_code: "SubscriptionDoesNotExist" });
        return;
      }
      res.json({ subscription });
    } catch (error) {
      next(error);
    }
  });
  router.delete(path, auth.requireAdminPermission(), async (req, res, next) => {
    try {
      const removed = await service
        .subscriptionOperations()
        .removeSubscription(req.params.queueName, {
          id: req.params.subscriptionId,
          generation: req.body?.generation,
        });
      if (!removed)
        throw new DeliveryStoreError(
          "StaleSubscription",
          "Subscription or queue was removed or replaced",
        );
      emitAdminAudit(
        req,
        "subscription.deleted",
        `queue=${req.params.queueName} subscription=${req.params.subscriptionId}`,
      );
      res.json({ success: true });
    } catch (error) {
      next(error);
    }
  });
  router.post(
    `${path}/members/:memberId/join`,
    auth.requireReceivePermission(),
    async (req, res, next) => {
      try {
        const member = await service
          .subscriptionOperations()
          .joinSubscription(
            req.params.queueName,
            { id: req.params.subscriptionId, generation: req.body?.generation },
            req.params.memberId,
            req.body?.leaseSeconds,
          );
        res.json({ member });
      } catch (error) {
        next(error);
      }
    },
  );
  router.post(
    `${path}/members/:memberId/heartbeat`,
    auth.requireReceivePermission(),
    async (req, res, next) => {
      try {
        const member = await service
          .subscriptionOperations()
          .heartbeatSubscription(
            req.params.queueName,
            { id: req.params.subscriptionId, generation: req.body?.generation },
            { id: req.params.memberId, token: req.body?.token, expiresAt: 0 },
            req.body?.leaseSeconds,
          );
        res.json({ member });
      } catch (error) {
        next(error);
      }
    },
  );
  router.post(
    `${path}/members/:memberId/leave`,
    auth.requireReceivePermission(),
    async (req, res, next) => {
      try {
        const removed = await service
          .subscriptionOperations()
          .leaveSubscription(
            req.params.queueName,
            { id: req.params.subscriptionId, generation: req.body?.generation },
            { id: req.params.memberId, token: req.body?.token, expiresAt: 0 },
          );
        if (!removed)
          throw new DeliveryStoreError(
            "StaleMember",
            "Member session expired, left or was replaced",
          );
        res.json({ success: true });
      } catch (error) {
        next(error);
      }
    },
  );
  router.post(
    `${path}/offset`,
    auth.requireReceivePermission(),
    async (req, res, next) => {
      try {
        await service
          .subscriptionOperations()
          .commitSubscriptionOffset(
            req.params.queueName,
            { id: req.params.subscriptionId, generation: req.body?.generation },
            req.body?.member,
            req.body?.offset,
          );
        res.json({ success: true });
      } catch (error) {
        next(error);
      }
    },
  );
}

import type {
  SubscriptionHandle,
  SubscriptionMember,
} from "../../client/types.cjs";
import { DeliveryStoreError } from "./DeliveryStore.js";

const tokenPattern =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

export function subscriptionId(value: unknown): asserts value is string {
  if (typeof value !== "string" || !/^[A-Za-z0-9_.:-]{1,128}$/.test(value))
    throw new DeliveryStoreError(
      "InvalidParameterValue",
      "Subscription/member ID must contain 1–128 letters, digits, dots, colons, underscores or hyphens",
    );
}
export function subscriptionHandle(
  value: unknown,
): asserts value is SubscriptionHandle {
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw new DeliveryStoreError(
      "InvalidParameterValue",
      "Subscription handle is required",
    );
  const handle = value as SubscriptionHandle;
  subscriptionId(handle.id);
  if (
    typeof handle.generation !== "string" ||
    !tokenPattern.test(handle.generation)
  )
    throw new DeliveryStoreError(
      "InvalidParameterValue",
      "Subscription generation is required",
    );
}
export function memberHandle(value: SubscriptionMember): void {
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw new DeliveryStoreError(
      "InvalidParameterValue",
      "Member session is required",
    );
  subscriptionId(value.id);
  if (typeof value.token !== "string" || !tokenPattern.test(value.token))
    throw new DeliveryStoreError(
      "InvalidParameterValue",
      "Member session token is required",
    );
}

/** Shared wire/storage syntax; FIFO policy is validated with queue configuration. */
export function isValidQueueName(name: unknown): name is string {
  return (
    typeof name === "string" &&
    name.length <= 80 &&
    /^[A-Za-z0-9_-]+(?:\.fifo)?$/.test(name)
  );
}

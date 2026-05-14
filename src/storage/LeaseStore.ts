// LeaseStore — pluggable durable lease bookkeeping (MQ-Phase 2).
//
// =============================================================================
// Why this exists
// =============================================================================
// Phase 1 (MessageStore + DurableBackedBatchedQueue) made message *bodies*
// durable but explicitly left lease state in memory:
//
//   "Lease state itself (which worker holds which envelope) is NOT durable
//    in Phase 1. If the process restarts while a lease is held, on boot the
//    envelope is loaded back as pending..."
//
// That semantic is correct for at-least-once delivery but it means
// receipt-handle bookkeeping doesn't survive a restart. The HTTP consumer
// sitting on a 30s visibility window during a crash sees its deleteMessage
// call fail with "Invalid receipt handle" after restart. That's tolerable
// for stateless workers (re-receive the redelivered message) but it loses
// useful diagnostic state: which worker held a stuck lease, how many
// attempts, when the lease was claimed.
//
// Phase 2 adds a durable LeaseStore so that:
//
//   1. Receipt handles survive a restart — the consumer that took a lease
//      before the crash can still ACK after the restart, IF the lease has
//      not yet expired. Otherwise the durable lease is auto-reaped by the
//      conditional-write sweep and the message goes back to pending.
//
//   2. The visibility-timeout sweep becomes globally consistent — a stuck
//      lease that survives a process death is reaped by the next sweep,
//      not lost forever (Phase 1 dropped it entirely because the inflight
//      Map was gone).
//
//   3. Observability — leases are queryable cross-process for debugging
//      ("which worker is sitting on this messageId?") and for future
//      rebalancing logic.
//
// =============================================================================
// Schema (DdbLeaseStore — single-table, same `MESSAGE_QUEUE_TABLE`):
//
//   PK = "queue#<queueName>"
//   SK = "lease#<receiptHandle>"
//   Attrs:
//     messageId        (string)  — envelope id
//     claimedBy        (string)  — workerId
//     claimedUntilMs   (number)  — epoch ms when lease becomes claimable
//     leasedAtMs       (number)  — epoch ms when lease was first taken
//     attemptCount     (number)  — receive-count at lease time
//     ttl              (number)  — epoch SECONDS for DDB TTL sweep
//
// Atomic claim/release:
//   - tryClaim: PutItem with condition
//       attribute_not_exists(pk) OR claimedUntilMs < :now
//     so a stale lease can be stolen but a live one cannot.
//   - release (deleteMessage success): DeleteItem with condition
//       attribute_exists(pk) AND claimedBy = :owner
//     ("only the holder may ack").
//   - extend (changeMessageVisibility): UpdateItem with condition
//       claimedBy = :owner AND claimedUntilMs > :now
//
// TTL: `ttl` field is `(claimedUntilMs / 1000) + LEASE_TTL_GRACE_S` so an
// expired lease lingers long enough to be observed by the sweep before
// DDB's background sweeper deletes it. Default grace = 1 hour.
//
// =============================================================================
// Phase-2 NON-GOALS:
//
//   - Cross-queue lease scans (no GSI yet — caller knows the queue name).
//   - Message-id → leaseId reverse lookup (intentional: the receipt-handle
//     is the source of truth for the consumer; the in-memory shadow map
//     in QueueInstance handles "which lease am I?" lookups during a single
//     process lifetime).
//   - Transactional message-delete + lease-release. The Phase-1 contract
//     already accepts eventual consistency (the body delete is best-effort
//     from completeBatch).
// =============================================================================

export interface LeaseRecord {
  readonly receiptHandle: string;
  readonly messageId: string;
  readonly claimedBy: string;
  readonly claimedUntilMs: number;
  readonly leasedAtMs: number;
  readonly attemptCount: number;
}

export interface LeaseStore {
  init(): Promise<void>;
  shutdown(): Promise<void>;

  /**
   * Atomically claim a new lease. Returns true on success, false if a
   * conflicting non-expired lease already exists for the same receipt
   * handle (vanishingly unlikely given UUID handles, but the conditional
   * write makes it safe). Best-effort durability — InMemory impl always
   * returns true.
   */
  tryClaim(queueName: string, record: LeaseRecord): Promise<boolean>;

  /**
   * Release a lease (success path — message acked + deleted). Conditional
   * on `claimedBy = owner` so stale workers cannot release a lease that
   * was re-leased after their lease expired. Returns true on success,
   * false if the lease was missing or owned by someone else.
   */
  release(queueName: string, receiptHandle: string, owner: string): Promise<boolean>;

  /**
   * Extend a lease's visibility window. Returns the new claimedUntilMs on
   * success, null if the lease was missing, expired, or owned by someone
   * else.
   */
  extend(
    queueName: string,
    receiptHandle: string,
    owner: string,
    newClaimedUntilMs: number,
  ): Promise<number | null>;

  /**
   * Look up a lease record by receipt handle. Returns null if missing.
   * Used during deleteMessage to verify the handle has not been reaped
   * by the cross-process sweep.
   */
  get(queueName: string, receiptHandle: string): Promise<LeaseRecord | null>;

  /**
   * Atomically remove all leases for a queue whose claimedUntilMs is
   * before `nowMs`. Returns the list of removed lease records so callers
   * can re-enqueue their envelopes. Used by recoverExpiredLeases.
   */
  reapExpired(queueName: string, nowMs: number): Promise<LeaseRecord[]>;

  /**
   * Delete every lease for the queue (used during deleteQueue cleanup).
   */
  clearQueue(queueName: string): Promise<void>;
}

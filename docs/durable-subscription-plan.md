# C5 durable subscriptions: implementation plan

Status: implemented in 0.5.0, 2026-10-26; local store and signed separate-process
acceptance verified. Production durable profiles remain gated on C9 host adoption,
migration and end-to-end readiness/result acceptance. No shared data was migrated.

## First prerequisite: retain accepted eligibility

The immutable append record must retain the original `eligibleAt` alongside
`sentAt` and `expiresAt`. Previously only the default delivery stored eligibility;
ACK deleted that delivery and permanently lost the accepted delay. Three actual
DynamoDB cases reproduce the missing field after ACK for queue-default delay,
an explicit zero override and a nonzero override. New writes now persist it in
the same acceptance transaction as the default delivery. The 34 store cases and
10 separate-process HTTP cases pass on Node 20.0.0 and 25.9.0 using an owned
DynamoDB Local container; it and the UUID-namespaced tables were removed afterward.
This validates the prerequisite and existing delivery semantics, not subscriptions.

Older append records have no provable eligibility timestamp. A materializer must
not silently treat those records as immediately eligible or use today's queue
configuration. Inventory them before enabling replay. When a live default delivery
still exists, a paused-writer migration can copy its eligibility conditionally.
When it is gone, the exact delay cannot be recovered. Require an explicit operator
choice to start after that legacy interval, or wait past the maximum accepted
delay and import with recorded provenance. No automatic shared-data migration.

## Owner boundaries and implementation order

1. Extend `DeliveryStore` with explicit subscription handles and worker sessions.
   Keep legacy `ConsumerGroupManager` and its unfenced offset API in the existing
   ephemeral compatibility path. A durable subscription is queue-scoped; a bare
   legacy group ID must never select durable state implicitly.
2. Make delivery keys, FIFO group keys and DLQ transfer identities scope-aware.
   Preserve the existing `default` keys byte-for-byte. The immutable append log
   remains queue-scoped; each subscription incarnation owns independent delivery
   attempts. Reuse the existing transactional claim/ACK/renew/unlink builders.
3. Implement subscription create/read/delete and bounded materialization in a
   focused storage module. Do not grow `QueueService` into another persistence
   implementation or copy a second version of the delivery transaction code.
4. Implement durable worker join/heartbeat/leave and generation-fenced offset
   commits. Membership never owns subscription lifetime. Keep offset observations
   separate from acknowledgement authority so an offset cannot skip unacknowledged
   deliveries by accident.
5. Add explicit queue-scoped HTTP routes and additive methods in the lightweight
   owner client. Reuse cancellation, signed transport, timeout/error handling and
   queue ACLs. Authoritative state is never an in-process group/receipt map.
6. Extend the real DynamoDB and separate-process fixtures, then release and test
   packed CJS/ESM consumers before downstream adoption. Keep runtime capability
   declarations gated until subscription and final host acceptance both pass.

## Persisted identities and transaction boundaries

- Subscription pointer: queue incarnation, subscription ID, random incarnation
  token, `earliest`/`latest` start policy, expansion cursor and committed offset.
  The pointer is separate from worker membership. Idempotent ensure must report a
  conflicting start policy rather than resetting an existing cursor.
- Latest creation reads the queue's accepted sequence and conditions creation on
  that sequence plus queue generation. A concurrent send therefore lands on one
  side of a well-defined boundary. Earliest starts at the retained log's beginning;
  it cannot resurrect logically expired history.
- Every expansion transaction checks queue generation and atomically advances the
  subscription cursor while creating that page's delivery copies. Compare the
  observed cursor and subscription generation. Never put copies and advance the
  cursor in separate writes. Concurrent expansion or a lost response must not
  recreate a copy already acknowledged by a worker.
- Query a bounded sequence interval, capped by the accepted sequence observed at
  the start. Paginate past expired/missing history; an empty filtered page is not
  proof of exhaustion. Advance only through the interval actually inspected.
- Copy delivery metadata and reference the retained append body. Preserve accepted
  eligibility and retention deadlines. Bound transaction item count and serialized
  bytes, including FIFO head/tail and previous-tail link writes. Batch entries for
  one FIFO group into one group update; DynamoDB forbids touching an item twice
  in a transaction. Cursor and head/tail races must retry from fresh observations.
- A subscription delivery carries its pointer identity/generation. Claim, expiry
  unlink, ACK, renew and DLQ transfer condition on that active generation as well
  as the queue incarnation. Receipt lookup alone cannot authorize mutation.
- DLQ identity includes source queue incarnation, subscription incarnation and
  sequence. Poison copies from two subscriptions must not suppress each other's
  transfer. Destination acceptance and source removal stay atomic.
- Explicit unsubscribe conditionally removes/retires the subscription pointer.
  Resubscribe creates a new random generation. Old deliveries may remain for
  later physical cleanup but cannot be claimed or mutated. Last worker departure
  only removes that worker's membership record; it never touches the pointer.
- Worker sessions have an incarnation token and a bounded expiry. Heartbeat,
  leave and offset commit compare the current token and subscription generation.
  Late heartbeats cannot revive an expired/replaced session. A joined member
  count is observational; receipts still arbitrate competing workers.
- Offset commits are monotonic, generation-fenced and require a live worker
  session. They cannot exceed the materialized sequence. Committing an offset
  does not delete delivery records; ACK is the sole successful-consumption
  transition. A future seek/skip operation needs a separate explicit contract.

## Wire contract and compatibility

Use `/queues/:queueName/subscriptions/:subscriptionId` for ensure/read/delete,
with explicit generation on mutation. Member/session operations live below this
resource. Queue administrators manage subscription lifetime; authorized receivers
join, heartbeat, leave, consume and commit offsets. Validate path identities,
body shapes, safe integers and generation tokens before storage mutations. Return 409
for stale subscription/session generations, never a successful no-op reset.

The existing receive endpoint may accept an explicit subscription handle; the
owner client's `receive` must send both ID and generation together. ACK/renew
derive the scope from the persisted receipt/delivery, so stale workers cannot
choose a different scope in their request. Legacy `consumer_group_id` remains
an explicit compatibility feature and fails in durable mode until deliberately
mapped through the new contract. No fallback from a failed durable lookup to memory.

## Required acceptance

Use two independent SDK clients and two compiled broker processes over an owned
loopback DynamoDB fixture. Include:

- Two subscriptions each receive their own copy; workers within one subscription
  compete for one current receipt. The default delivery remains independent.
- Queue-default and explicit delays survive expansion after default ACK and
  broker replacement; old history without eligibility fails explicitly.
- A latest subscription races enqueue without skipping or duplicating its boundary.
- Page/cursor interruption, a lost committed response and concurrent expansion do
  not resurrect ACKed copies. Exercise FIFO batches, empty filtered pages and
  retention between discovery and transaction commit.
- All members leave or expire; sends continue; replacement/rejoin consumes the
  retained backlog. Joining the same member ID rotates its session token.
- Unsubscribe races expansion, claim, renewal, ACK and offset commit. Old tokens
  all fail after re-subscription, including a delayed heartbeat and queue recreation.
- Per-subscription FIFO/DLQ isolation, competing last-head removal/expansion,
  unavailable DLQ target and uncertain transaction outcomes preserve source work.
- HTTP authorization, stale-generation errors, cancellation during long polling,
  readiness on store loss and bounded shutdown are verified through the owner client.
- Inventory and dry-run migration report unsupported legacy records without
  modifying them. Any actual import needs intake pause, generation fencing,
  count verification and a tested rollback/forward-recovery procedure.

Physical cleanup, per-queue sequence contention and throughput measurement remain
explicit operational limits. A DynamoDB Local correctness pass does not establish
AWS capacity or managed-nosql-store transaction compatibility.


## C5 acceptance record — 2026-10-26

The implementation shares the existing transaction/receipt/FIFO authority.
`DdbSubscriptions` owns lifetime, bounded expansion and member sessions; explicit
HTTP/client methods expose it without changing legacy group semantics. Queue
ACLs also protect ACK and visibility extension. A custom store without the new
optional subscription port fails explicitly.

All 28 subscription store cases pass against real DynamoDB Local on Node 20.0.0
and 25.9.0. They include independent copies, competing workers, last-member exit,
original delay, atomic latest/send boundaries, lost-response/cursor races, all
unsubscribe mutation races, token replacement/expiry, FIFO head/expansion races,
retention during expansion, two-scope standard/FIFO DLQ, unavailable targets,
lost committed DLQ response, the 1MB query boundary, cancellation, malformed
options, queue recreation and read-only legacy inventory. The 34 existing
default-delivery cases also pass on both runtimes.

The 14 signed separate-process cases pass on both runtimes. The additions prove
subscription backlog after SIGKILL/replacement, cross-process generation fencing,
parked poll cancellation, and the actual inventory CLI's complete/incomplete/
incompatible outcomes. Thirteen API permission/boundary cases and 28 owner-client
cases pass; the client checks exact signed subscription targets, invalid successful
responses and missing-resource distinctions.

`inventory-subscription-history.mjs` performs a bounded, body-free, read-only scan
using the public client. It pins queue generation and the accepted sequence
boundary. It detects incompatible retained records and never modifies eligibility,
imports data, advances a subscription or resets a queue. Physical cleanup,
actual imports and host deployment remain separate work. For old records with
unrecoverable eligibility, an operator must deliberately choose a compatible
new starting boundary or wait for retention; there is no inferred repair.

Membership/visibility leases use application time and require synchronized clocks
and bounded storage latency. Replacement-token and generation checks are atomic;
this is not a server-clock or cross-region lease guarantee. Local correctness
does not establish production capacity or alternative DynamoDB-wire compatibility.

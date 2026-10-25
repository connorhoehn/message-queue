# Transactional delivery state (C3–C5)

Status: initial store implementation, 2026-10-25. The released 0.3.0 client does
not repair queue storage. `src/storage/delivery/DdbDeliveryStore.ts` now implements
the standard competing-consumer lifecycle in a separate v2 namespace. It is
**not wired into QueueService or the server**. The C0 characterization still
describes the active legacy DDB path; runtime preflight continues to reject
durable profiles. The full implementation and acceptance below remain required.

## Verified store checkpoint

`test/integration/ddb-delivery-store.test.ts` exercises real transactions using
independent clients and a UUID-owned DynamoDB Local table. It covers concurrent
ensure/enqueue/claim, replacement-client visibility and receive count, receipt
rotation, stale ACK/renewal, ACK-versus-renewal races, accepted delay, pagination,
queue-generation fencing, logical retention, failed writes, uncertain responses,
append retention after ACK, and cancellation before mutation. An opted-in run
fails when the local endpoint is unavailable; it never passes a no-op body.

Run with `MQ_DDB_INTEGRATION=1 DYNAMODB_ENDPOINT=http://127.0.0.1:8000 npm test --
--runInBand test/integration/ddb-delivery-store.test.ts`. The test accepts only
loopback HTTP endpoints and deletes only its own table. Build and changed-file
lint are also required. This proves store semantics, **not separate-process HTTP
recovery, host readiness or scale**.

The current store rejects FIFO, redrive, enforced schemas and quotas explicitly.
Subscriptions, host connection lifecycle, physical cleanup of retired generation
partitions, migration tooling, and the QueueService adapter are not implemented.
Only append bodies and receipt indexes carry delayed GC timestamps; delivery
records require explicit cleanup. The constructor accepts an existing document
client and table and never provisions infrastructure. Claim discovery is bounded
and returns an advisory cursor; a host must resume it and wrap after the end.

## Ownership

Introduce a message-queue-owned delivery store. It authorizes enqueue, claim,
renewal, acknowledgement and dead-letter transfer. QueueInstance can cache
discovery results, but an in-memory queue, FIFO lock or receipt map cannot
authorize a durable transition. Retain the memory implementation for the local
ephemeral profile.

Use a distinct `v2` key namespace and queue generations. Do not hydrate old
message bodies into new delivery state automatically: that would discard their
visibility, group and delay semantics again. No old/new writer overlap is a
supported migration mode.

## Records and conditional transitions

- A queue pointer stores the normalized configuration, schema version, active
  generation and next ordered sequence. Every mutation conditions on its active
  generation. Deleting/recreating a name must not revive an old receipt or worker.
- An immutable append record stores the accepted body, metadata, enqueue sequence
  and logical retention deadline. This record supports future group subscriptions
  after the default competing-consumer delivery has been acknowledged.
- Each delivery scope has separate ordered delivery records: eligibility time,
  retention deadline, receive count, current receipt and lease deadline. Default
  delivery is one scope. A subscription generation is another scope.
- Receipt records index the current delivery identity and scope. They are lookup
  aids; the delivery record's current receipt is the authority.
- FIFO groups have durable head/tail state and linked delivery order. Enqueue,
  claim and removal update/check that state transactionally. A later eligible
  message must not bypass an earlier delayed or leased head.

Enqueue atomically advances ordering, retains the append record and creates the
default delivery. FIFO deduplication reservation belongs in this transaction,
not in a preceding successful-looking write. A failed enqueue cannot reserve a
dedup ID without retaining its message.

Claim atomically compares the observed delivery generation/attempt and eligibility,
increments the receive count, sets a new receipt/deadline and inserts its receipt
index. FIFO claim also checks the group head. Competing claim refusal returns no
delivery; a persistence error is an operation failure, never a memory fallback.

ACK deletes the delivery and receipt only when that receipt is still current,
unexpired and in the active queue/subscription generation. Renewal uses the same
conditions and atomically replaces the receipt index when rotating the receipt.
Neither operation trusts a process-local owner map. A stale receipt cannot change
the next attempt even when the old worker reconnects to another queue process.

Dead-letter movement commits destination retention before releasing the source
in one transaction. Destination enqueue, source removal, FIFO progression and
transfer identity must agree atomically. A target outage retains the source.
Self-targeting/cyclic policy validation and uncertain-response retries require
explicit tests; successful transfer cannot depend on an in-memory diagnostic.

## Subscriptions

Keep subscription lifetime separate from live workers. A subscription stores its
generation, earliest/latest starting position and materialization cursor. A
bounded transaction copies a page of append records into that scope and advances
its cursor together. Cursor/generation conditions prevent replay of an already
acknowledged copy after a retried expansion. No fire-and-forget fan-out.

Last-member departure removes membership only. Explicit unsubscribe fences the
generation; re-subscription gets a new one. Old offset commits, ACKs and worker
heartbeats must fail against the new generation. The legacy ephemeral consumer
group API remains a deliberate compatibility mode, not an implicit durable
subscription.

## DynamoDB constraints and bounds

Use `TransactWriteItems` for these transitions, not `BatchWriteItem`. Put each
item's predicate on its own update/delete; a transaction cannot both condition-
check and update the same item. Keep transactions below both the 100-item and
4 MB limits, including duplicated payload bytes during expansion. Retry
conditional contention separately from unavailable storage. A stable transaction
token helps uncertain retries, but its ten-minute window is not a permanent
business idempotency guarantee. [AWS transaction semantics](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html).

Candidate discovery must paginate even when a filtered page returns no eligible
messages. Query limits apply before filtering; an empty page is not an empty
queue when `LastEvaluatedKey` exists. Use bounded pages and cancellation rather
than hydrating the entire retained log. [AWS query semantics](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Query.KeyConditionExpressions.html).

Logical retention controls delivery. Physical TTL is cleanup, not a lease clock.
Do not TTL-delete delivery/list nodes whose disappearance would strand a FIFO
head or break an offset transition. Unlink them transactionally first. Append
bodies and expired receipt indexes can use delayed physical cleanup; no reader
may expose a logically expired message merely because its bytes remain.

An ordered per-queue sequence is a contention point. This design does not claim
unbounded per-queue throughput. Measure that limit separately after correctness;
keep the store interface independent of physical partitioning so sharding does
not require application/client changes. Leases also require an explicit bounded
clock-skew assumption; receipt fencing remains necessary even with synchronized
clocks.

## Acceptance and migration

First prove the store directly against a UUID-owned DynamoDB Local table using
two independent clients. Then run separate queue processes over HTTP. Required
cases include restart visibility, accepted delay, simultaneous claim, stale ACK
and renewal, durable receive count, write/response failure, FIFO head blocking,
dedup after ACK/restart, retention, atomic DLQ and subscription generation races.
Close/delete only the clients/tables those tests create.

Keep durable/replicated capability declarations unavailable until their complete
store and process tests pass. A database endpoint or successful body write is
insufficient evidence. Host readiness must also probe required storage and stop
admission during drain or ownership loss.

Migration needs a dry-run inventory, intake pause, live-attempt drain or explicit
transfer, generation-scoped import, count verification and retained legacy data.
Rollback after v2 writes requires a tested reverse transfer; changing the package
pin alone is not rollback. No shared stack migration or cloud deployment is
authorized by the local characterization harness.

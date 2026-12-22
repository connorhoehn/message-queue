# Changelog

## Unreleased

- Durable-backed queue (`ddb`): a delayed message is written to the table when it is accepted and returns to its timer after a restart. Before, it lived only in memory.
- FIFO: a message whose visibility timeout passed goes back to the head of the queue, not behind younger messages of its group.
- `ddb`: acknowledging a message deletes its row by key; before, a row past the first 1 MB of the queue stayed and was delivered again after a restart. `MessageStore.deleteMessage` takes an optional third argument, the send time.
- `ddb`: batch writes DynamoDB leaves unprocessed are resent, and the send fails if some stay unprocessed.
- FIFO: a send that failed to store no longer holds its deduplication id for five minutes.
- The replay log is capped at 64 MB of bodies per queue as well as 10,000 messages.
- `ddb-v2`: a receive that fails part-way returns the messages it had already leased. A missing or incompatible dead-letter target no longer fails the receive: the message stays in the source queue, an error is logged at most once a minute, and the rest of the queue is delivered.
- `ddb-v2`: a message whose lease expired is found again when it is due, also while newer messages keep arriving.
- `ddb-v2`: `changeMessageVisibility` keeps the receipt handle (`new_receipt_handle` is the same value), and a standard queue accepts a delete after the visibility timeout as long as nobody received the message again. FIFO queues still refuse it.
- `ddb-v2`: deleting a queue also removes its rows, in the background. Delivery rows of standard queues carry `ttl`. Startup warns when time to live is not enabled on the table.
- `ddb-v2`: `message-queue storage clean-deleted-queues` finds rows left by queues deleted before this release, or by a cleanup cut short, and removes them with `--apply`. It reads the table in bounded, resumable runs and is safe while the service runs.
- `ddb-v2`: concurrent sends to one FIFO group are retried. Before, two that overlapped could fail with "multiple operations on one item".
- `ddb`: listing the partitions of a consumer group, and clearing a group, work on DynamoDB (`partition` is a reserved word there).

## 0.7.2 — 2026-12-08 — visibility extension keeps the caller's own message

- `changeMessageVisibility` extends the caller's lease in place instead of nacking the message and re-leasing the front of the queue. Before, a second consumer receiving during the extension could take the extended message, and the extender got (and later deleted) a different job. The receipt handle still rotates; the old one stops working. `visibility_timeout: 0` returns the message to the queue at once and returns no new handle.
- `deleteMessage` and `changeMessageVisibility` refuse a handle whose lease is no longer the one the queue holds for that message (swept and re-leased to another consumer): "Receipt handle is no longer active for this message".
- `visibility_timeout: 0` returns no new handle on the in-memory and durable-backed queues; the DynamoDB delivery mode still returns one.
- **HTTP status for stale handles (client-visible).** "Receipt handle has expired" now answers 410 `ReceiptHandleExpired` and "Receipt handle is no longer active for this message" 409 `ReceiptHandleNotActive`. Both were 500 `InternalError`, which clients read as a server fault. The bundled `HttpMessageQueue` client treats both like `InvalidReceiptHandle`: `ack` returns `false` and `extend` returns `{ success: false }` instead of throwing. A caller that matched on 500 for these must match the new codes.
- Durable-backed queue: a handle that this process rotated out (extension) or handed back (`visibility_timeout: 0`) is refused even when releasing its durable lease record failed. Before, that leftover record let the old handle delete the message through the cross-process path once it was pending again.
- Tests: `ChangeMessageVisibility.race.test.ts` reproduces the race with a lease store that holds the extension mid-call (three of its first five cases fail on 0.7.1), and two durable-backend cases with a failing lease-store release (both fail without the fix); the stale-handle assertions now check the error message.

## 0.7.1 — 2026-12-01 — service-runtime 0.8.1, distributed-core 0.52.0

Pins move: service-runtime 0.7.3 to 0.8.1 (b4dcec13), distributed-core 0.51.2 to 0.52.0 (db7d7299). No code change.

## 0.7.0 — 2026-11-07

- Package renamed to `@connorhoehn/message-queue` (GitHub owner move); no API change; consumers change the import scope. `@connorhoehnslalom/message-queue` is not published again.

## 0.6.7 — 2026-11-07

- One dev flag: `INSECURE_DEV_MODE=true` (ignored in production) is the only thing that opens a security default; the host reads it once (`announceInsecureDevMode()`) and passes `insecure` to `ServiceAuth`, `loadConfig` and `createApp`. Without it: no service-auth secret answers 503 (no `NODE_ENV` check any more), queue ACLs default on, `HOST` defaults to `127.0.0.1`, `CORS_ORIGINS` defaults to none (the image sets `HOST=0.0.0.0` and `NODE_ENV=production`; Helm default CORS is empty). `/health` adds `insecureDevMode: true` while on. `npm run dev` and `docker-compose*.yml` set the flag. service-runtime pinned to 0.7.3.

## 0.6.6 — 2026-11-07

- Bump distributed-core to 0.51.2. No code changes needed.

## 0.6.5 — 2026-11-07

- Bump distributed-core to 0.51.1 (security releases 0.51.0/0.51.1).

## 0.6.4 — 2026-11-07

- Helm `auth.allowedServices` defaults to the known internal callers (`event-catalog`, `orgiq-middleware`, `platform-api`, `realtime-examples`), so `helm install` renders out of the box; it still fails loudly if the list is emptied. A failed schema lookup (fail-open path) now increments `schema_lookup_failed_total` on `/metrics`.

## 0.6.3 — 2026-11-07

- Queue create/put need `MQ_ADMIN_TOKEN`; `GET /queues` lists only queues the caller's token holds a permission on (all of them for the admin token); consumer-group routes need receive permission on the group's queue (bound at first create/join; delete and offset commits need queue admin; listing all groups needs the admin token); Helm accepts `auth.allowedServices` as a list; the schema lookup sends `EVENT_CATALOG_AUTH_TOKEN` as a bearer. If the catalog lookup still fails (401, timeout, any non-404 error) the publish path fails open: the message is accepted without validation and a warning is logged, cached for 60 s.

## 0.6.2 — 2026-11-07

- Authentication on by default: Helm sets production mode, reads both auth secrets from a Kubernetes Secret, enables the network policy and refuses to render without `auth.allowedServices`; queues with no access list are denied once auth is on; ACL, quota, audit and schema-read routes need `MQ_ADMIN_TOKEN`; search, DLQ, attributes and inspect need receive permission; redrive needs send permission on the target; ACL responses, logs and audit rows never carry token values.

## 0.6.1 — 2026-11-04

- Move `distributed-core` from v0.48.0 to v0.50.1 (`eea5c874`) and `@connorhoehn/service-runtime` from v0.5.1 to v0.6.1 (`c5f36e4`, same DC sha), so installs carry a single distributed-core copy instead of nesting 0.48.0. The root, `/messaging-queue`, `/replication` and `/transport` symbols this package imports are unchanged; no code change. Default suite: 132 suites / 1,564 tests pass.

## 0.6.0 — 2026-10-27

- Legacy `ddb` → `ddb-v2` data migration: `scripts/migrate-legacy-delivery.mjs import|reverse [--apply]`. Import carries every unexpired message under its original id, body (decompressed), attributes, FIFO group/dedup id, send time, delay and retention, dead-letter targets first; a ledger row per message commits with its enqueue (`DdbDeliveryStore.importMessage`), so reruns resume without duplicates. Refuses live legacy leases, v2 queues with other writes and unsupported configuration; detects a legacy writer by rereading its rows; verifies ledger, sequence and v2 counts. `reverse` is the rollback: legacy ends up holding exactly v2's undelivered messages (all or nothing; refuses subscriptions and, unless accepted, delay loss). Legacy rows are never deleted by an import.
- Proven against DynamoDB Local with legacy rows written by the legacy `QueueService` and read back by the legacy broker after a reverse transfer. No shared or cloud table was migrated.

## 0.5.3 — 2026-10-27

- Enable `MESSAGE_QUEUE_PROFILE=durable-replicated` for the `ddb-v2` store: it now declares `shared-delivery`. Every claim, receipt, delay, redrive and subscription decision is already a conditional DynamoDB write and the only per-process state is a scan hint, so this is a declaration backed by evidence, not a code change. The evidence is the replicated C9 host matrix: realtime-examples `acceptance.py --durable-result` with `MQ_REPLICAS=2` ran two brokers behind one service name; each was SIGKILLed in turn while the survivor finished the accepted outbox events, the consumer's projections and a WebSocket reader's revisions, with both replicas serving receives, alongside the full single-broker matrix (16 events, 16 results, contiguous revisions).
- `MESSAGE_QUEUE_REPLICAS` must still agree with the profile (`durable-replicated` needs 2 or more; the other profiles exactly 1). Memory and legacy `ddb` stay local-ephemeral; fresh `ddb-v2` tables only.

## 0.5.2 — 2026-10-26

- Enable `MESSAGE_QUEUE_PROFILE=durable-single` for the `ddb-v2` store, including under `NODE_ENV=production`. It declares persistent delivery, atomic claim, fenced receipts, durable scheduling, redrive and subscriptions after passing its owner acceptance and the C9 host matrix: realtime-examples `acceptance.py --durable-result` ran platform-api's outbox -> broker -> consumer -> idempotent projection path against this broker as `durable-single` in production mode, across broker, consumer and store SIGKILL, redelivery of committed results and a stale completion, with one business result per event.
- `durable-replicated` stays refused (`shared-delivery` is not declared) until a replicated host matrix passes. Memory and legacy `ddb` stay local-ephemeral. Fresh `ddb-v2` tables only; legacy data still needs the paused-writer migration.

## 0.5.1 — 2026-10-26

- `ddb-v2` accepts message retention up to 365 days. The legacy store created queues with the 30/90/365-day retention event-catalog declarations request, so the 14-day cap refused those policies (found by the C9 durable-result harness when platform-api's work-graph queue was rejected with `InvalidParameterValue`). Retention only sets body expiry.
- The image builds again: the builder stage copies `scripts/build.mjs`, which `npm run build` has invoked since 0.4.2, and the runtime image ships the read-only subscription history inventory CLI.
- Full default suite (132 suites / 1,563 tests) and the 76 DynamoDB Local store, subscription and HTTP cases pass. Durable profiles remain gated on C9 acceptance.

## 0.5.0 — 2026-10-26

- Add explicit queue-scoped durable subscriptions to experimental `ddb-v2`: independent delivery/FIFO/DLQ generations, atomic bounded materialization, earliest/latest boundaries, and backlog independent of worker lifetime. Default delivery keys and legacy ephemeral APIs remain compatible.
- Add token-fenced member sessions and monotonic offsets. Offset observations cannot acknowledge or skip deliveries; unsubscribe/recreate invalidates old receipt, membership and progress mutations.
- Publish additive signed client methods and queue-authorized HTTP routes. ACK and visibility renewal now also enforce receive permission. Invalid durable handles never fall through to memory or default delivery.
- Add a bounded read-only history inventory API/CLI. It pins queue generation and an accepted sequence boundary, reports missing original eligibility without bodies, and exits unsuccessfully for incomplete/incompatible scans. Replay refuses unsupported old records; no migration or reset runs automatically.
- Verify 28 subscription store cases plus 34 default-delivery and 14 separate-process HTTP cases on Node 20.0.0 and 25.9.0, including cursor/ACK races, expiry, FIFO expansion, uncertain DLQ responses, SIGKILL recovery and inventory. Durable production profiles remain gated on C9 host/result/readiness acceptance; capacity and data import remain outside this local correctness release.

## 0.4.2 — 2026-10-26

- Clean generated output before compilation. A release comparison found retired forwarding/cluster/priority-queue modules still included when packing a long-lived checkout. The ESM build script removes only this package’s `dist` and invokes its local compiler; it is included in the package for git prepare/prepack. Fresh and long-lived checkout artifacts must match.

## 0.4.1 — 2026-10-26

- Persist the accepted eligibility timestamp in immutable append history, so ACK does not erase the original delay needed by future subscription replay. Three real DynamoDB regressions fail before the fix; all 44 store/separate-process HTTP cases pass on Node 20 and 25 afterward. Existing append rows without this field require explicit replay/migration handling.
- Record the C5 implementation and failure-test plan in `docs/durable-subscription-plan.md`. Subscription APIs and production durable profiles remain unavailable; this release is their append-history prerequisite only.

## 0.4.0 — 2026-10-26

- Add bounded `HttpMessageQueue.ready()` and raw `attributes()` queries for event-catalog adoption. Both share signing, cancellation, response-body deadlines and explicit errors with message operations. Readiness calls the dependency-aware root `/ready` endpoint. Experimental `ddb-v2` and all limitations below are included in this additive release; durable production profiles remain disabled.

- Derive FIFO deduplication scope from persisted policy, even when a direct store caller supplies a stale/conflicting queue handle. The real DDB scope regression fails before the fix and passes afterward.
- Add transactional FIFO group head/tail links, five-minute queue/group-scoped producer deduplication, retention unlinking, and atomic automatic dead-letter transfer to `ddb-v2`. Queue deletion/recreation and current receipts fence every transition. Policy creation rejects missing/mismatched targets and cycles while condition-checking the target chain's generations. Transfer identity cannot be suppressed by a producer dedup reservation; failed transfer retains the source. Broker metadata is excluded from the producer size allowance so DLQ provenance cannot strand an accepted body. Thirty-one real DDB store cases and ten separate-process HTTP cases cover the combined lifecycle. The HTTP and storage layers now share `.fifo` name validation. Durable profiles/subscriptions, operator redrive/replay, migration and scale remain unavailable or unaccepted.
- Stop a legacy queue's runtime when deleting it, including peer deletion, so its timers and parked receives do not outlive the queue. Keep drain admission separate from final shutdown so accepted receipts can still be acknowledged.
- Route Supertest fixtures to their listener's actual IP family. A real same-port IPv4/IPv6 test proves requests do not reach an unrelated listener; enable it with `MQ_IPV6_TEST=1` on an IPv6-capable host. Default URL-family tests remain portable to IPv4-only CI.
- Pin service-runtime v0.5.1 for bounded, truthful shutdown and the early Node 20 keep-alive drain fix. The separate-process HTTP acceptance also runs on Node 20.0.0; the client import/require and browser-type boundaries are unchanged.
- Wire standard transactional delivery through the existing QueueService/HTTP API under explicit `ddb-v2` selection and a separately named, pre-provisioned delivery table. Add bounded storage operations, fresh queue discovery, table readiness, partial-start rollback and receive cancellation before HTTP drain. Separate-process signed HTTP cases cover SIGKILL recovery, competing claims, stale receipts, delayed delivery, storage outage and shutdown. Durable subscriptions/profiles remain unavailable; no existing consumer pin or shared stack is migrated.
- Add the transactional v2 delivery store: generation-fenced enqueue/claim/ACK/renewal, persisted delay/retention/receive count, bounded discovery, and retained append history. Real DynamoDB Local store contract tests cover the lifecycle and the C4 policies above. Subscriptions remain open and durable profiles remain disabled.
- Preflight explicit queue profiles and replica counts before opening stores or listeners, using service-runtime capability evaluation. Collect invalid selectors and unsupported guarantees without echoing configuration values.
- Reject production/durable claims for the legacy body-only DDB implementation. Its transactional replacement and migration remain in progress; this is not a claim that durable profiles are available.
- Record v2 delivery/receipt/FIFO/subscription design and preserve the existing storage-kind resolver import as a compatibility re-export.

## v0.3.0 - 2026-10-25

- Publish `./client` and browser-safe `./types`. The HTTP client shares one implementation between Node import/require, signs through service-runtime 0.5.0, bounds requests through response bodies, supports cancellation and visibility extension, and preserves explicit broker errors / Retry-After.
- Queue ensure is strict by default; only an explicit `allowConflict` inspection returns a conflicting definition. Stale receipts are distinguished from queue absence and validation errors. Existing REST routes and root imports remain available.
- Add a build-on-git-install hook and build before packing, so git and tarball consumers receive the client artifacts. Server message/configuration types re-export the same definitions.
- Queue metadata now includes `FifoQueue`; the signed client-to-broker integration covers ensure, send, receive, renewal, ACK and inspection.
- This client release does not repair the known durable store semantics; the C0 characterization and single-process limitation remain applicable.

## v0.2.3 - 2026-10-14

- Maintenance (lane M1): distributed-core `ad0cec61` (0.46.1) -> v0.48.0 at the
  full sha `077d7594cc412e3153ace47ce0f0b4be60df84d5`; service-runtime 0.4.0 ->
  0.4.1 (`5f7275e`). One distributed-core copy in the install tree.
- The service starts tracing, so the OpenTelemetry exporters stay as this repo's
  own dependencies, moved to the ranges distributed-core now declares as
  optional peers (auto-instrumentations ^0.77, sdk-node and OTLP exporter
  ^0.219, plus `resources` ^2 and `semantic-conventions` ^1.41).
- Docs: CLAUDE.md now names the real pin and lists the `/replication` import;
  README install line points at `connorhoehn/`.

## Unreleased

- Durable acknowledgements now commit MessageStore deletion before releasing
  the in-memory lease, using distributed-core v0.46.1. A failed delete reports
  failure and retains the receipt for retry; expiry cannot race the commit.
- Recovered receipts remove both the durable body and receipt. Previously they
  released only the receipt and reported success while the body replayed.
  A receipt cannot remove a body already leased by a new consumer.
- Queue operations now check per-item completion failures rather than silently
  ignoring them. This does not add multi-process ownership or durable delays.

- Reject unknown `MESSAGE_QUEUE_STORE` values instead of silently choosing
  volatile memory storage. Unset/blank still uses the development default.
- Forward the SSH agent in Compose builds for private pinned dependencies.

## v0.2.2 (2026-05-22)

### Added
- Prometheus metrics: audit lifecycle (`mq_audit_entries_total{action,resource}`, `mq_audit_failures_total{action,reason}`), redrive operations (`mq_redrive_total{queue,outcome}`), consumer group health (`mq_consumer_group_active_members{group}`, `mq_consumer_group_committed_offset{group,queue}`)
- Grafana dashboard panels for all new metrics (panels 15–20, rows 40–52)
- Prometheus alert rules: `MqAuditFailureRate` (fires when audit failure rate > 0.1/s for 5m), `MqBackpressureSustained` (fires when 429 rate > 1/s for 5m)
- All new metrics exposed at existing `/metrics` Prometheus endpoint
- Note: `mq_message_processing_duration_ms` histogram deferred — no receive-timestamp is propagated to the delete path today; requires protocol-level change

## v0.2.1 (2026-05-22)

### Added
- P5.4 backfill: audit producers for queue lifecycle (`queue.created`, `queue.deleted`, `queue.attributes.changed`, `queue.purged`), schema (`schema.set`, `schema.removed`), ACL (`acl.set`, `acl.removed`), and redrive (`dlq.redrive`) operations

## v0.2.0 (2026-05-22)

### Added
- P4: Event-catalog binding (idempotent queue create, advisory schemas, DLQ event ref)
- P5.1: Per-client quotas + admin CLI
- P5.2: `mq admin stats` operator CLI
- P5.3: Backpressure with HTTP 429 + Retry-After (proportional retryAfter based on queue fullness)
- P5.4: Durable audit log (InMemory + DDB) with 7-day TTL for enqueue/dequeue/delete/depth_exceeded events
- ConsumerGroup fan-out demo (`test/integration/two-consumer-groups-fan-out.test.ts`)
- ACTIVITY_RECORDED constant registered in event-catalog/queue-names.ts
- ConsumerGroupOffsetStore: InMemory + DDB variants
- DC PeriodicSweep adoption — retire 4 raw setInterval patterns
- Schema validation default-on (disable with `SCHEMA_VALIDATION_ENABLED=false`)
- OTel span coverage for message lifecycle (Phase 3)
- Chaos battery: single-node storage/abort/shutdown scenarios
- Throughput benchmark harness (10k msg/s target)
- Idempotency-Key on POST `/queues/:name/redrive` (P4.4)

### Changed
- DC pin v0.33 → v0.34 (SubscriptionTracker + RedisPubSubManager on root barrel)
- Adopted DC `withTimeout`, `retryWithBackoff`, `parseEnvNumber`, `isProduction`, `isNetworkTransient`, `withSpan`, `assertRequiredInProd` — retired equivalent hand-rolls
- `requireServiceAuthRawHttp` adopted from service-runtime (−348 LOC)
- `/health` + `/ready` contract locked; aligned with DC v0.20.0+ MembershipEntry shape
- WS stability primitives adopted from DC (heartbeat, safe-send, connection set, error handler)

### Removed
- `CrossDCReplication.ts` (304 LOC, CDC-1+CDC-2 unfixed bugs; retired Raft architecture)
- `ClusterManager.ts` (148 LOC, archaeology)
- `docs/clustering.md` (described retired Raft cluster architecture)
- Admin UI ReplicationStatus page and cluster-topology page (post-Raft dead surfaces)
- Broken cluster admin routes + CLI cluster subcommand (post-Raft removal)
- Forwarding middleware + PriorityQueueInstance scaffolding (unwired post-Raft)

### Known Issues
- P5.5 WS admin fan-out: design-blocked on Raft retirement; redesign options tracked in ROADMAP

## v0.1.0 (initial)

- Core queues — FIFO + standard
- DDB + InMemory message stores
- Visibility timeout + change-visibility
- DLQ + redrive
- Operator UI (Vite + React)
- HTTP API and CLI for all queue operations
- Prometheus-compatible metrics endpoint

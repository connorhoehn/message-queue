# message-queue Roadmap

> Updated 2026-05-13 after the 6-project platform audit established the
> M1–M4 platform milestones. Phase 1/2/3 framing preserved from prior draft;
> Phase 4 (event-catalog binding) added.

## Charter (one paragraph)

A TypeScript/Node.js SQS-compatible message queue service. Byte-pass-through
durable transport — no schema validation at the queue layer (event-catalog
owns schemas; message-queue owns delivery). Single-node Phase 1 shipped;
multi-node Raft clustering (formerly Phase 2) pivoted away from and removed
2026-05-17 — see Phase 2 section below. Active work is Phase 4 (event-catalog
binding) and Phase 5 (operational excellence), with Phase 3 production
hardening backfilled as items mature.

## Platform context

message-queue is the **durable backbone (M2)** of the 6-project platform.
Every durable platform event ends up here:

- `event-catalog/src/client/durable.ts` resolves "durable transport" to
  message-queue via `MESSAGE_QUEUE_URL`.
- `platform-api/src/services/outbox-drainer.ts` drains its DDB outbox into
  message-queue.
- Future: `platform-api` ingest engine flips source-of-truth to message-queue
  (platform-api Phase P4).
- Future: `pipeline-worker` consumes pipeline events from message-queue
  (platform-api Phase P6 / M4).

The four platform milestones and 7-service target topology are documented
in audit memory at
`~/.claude/projects/-Users-connorhoehn-Projects-websocket-gateway/memory/`.

## Reality check

What's done (Phase 1):

- ✅ Express HTTP API on port 3000, admin UI on 5179.
- ✅ Full SQS semantics: send/receive/delete, visibility timeout (0–43,200s),
  delay (0–900s), DLQ with max-receive-count, FIFO with group-id + dedup,
  batch operations (1–10).
- ✅ Consumer groups with partition assignment (range + round-robin).
- ✅ React 18 admin dashboard (Vite).
- ✅ CLI tool (`mq` bin).
- ✅ `distributed-core` integration (pinned `#distributed-core-v0.38.1`):
  `InMemoryBatchedQueue`, `InMemoryQuotaManager`, `InMemorySchemaRegistry`,
  `JsonSchemaValidator`. (Phantom Phase 2-era imports —
  `InMemoryDedupStore`, `InMemoryDelayedStore`, `InMemoryDeadLetterQueue`,
  `HashPlacement`, `Cluster` value, `RaftStateMachineBase`,
  `MultiRaftCoordinator` — were dropped during post-Raft retirement and
  are no longer imported from src/.)
- ✅ 86 jest test suites (unit + integration + e2e + property + stress
  + benchmarks) plus a separate Playwright admin-UI e2e set.
- ✅ OpenTelemetry tracing, Prometheus metrics, pino structured logs.
- ✅ Tiltfile + Helm chart for K8s StatefulSet deployment.

In flight (Phase 4 + Phase 5, partial):

- ✅ Idempotent `PUT /api/v1/queues/{name}` (P4.1).
- ✅ Operator CLI `mq admin stats [--queue=NAME]` (P5.2).
- ✅ Prometheus counters for DLQ routing + consumer-group rebalance.
- ✅ Structured error context (queueName, messageId, consumerGroup) on
  `logger.error()` sites.
- ✅ Advisory per-queue JSON Schema declaration (P4.2) — shipped
  commit `7a765e0`. Inline schemas default to advisory; opt-in
  enforcement via `?enforce=true` on the PUT route or
  `message_schema_enforce: true` on the QueueConfiguration.
- ✅ DLQ entries carry origin `EventDeclaration` reference (P4.3) —
  shipped commit `e9913b5`.
- ✅ Redrive contract honors idempotency keys (P4.4) — MQ shipped
  (`dadf0b1`); event-catalog uses a different replay model so the
  endpoint is currently only exercised via CLI / direct operators.
- ✅ Quotas user-facing surface (P5.1) — shipped commit `34d9b9f`.
  `mq_quota_throttled_total{client_id,direction}` metric, single-
  client `GET /admin/quotas/:clientId`, top-level `mq quotas` CLI.
  Per-queue rate limits remain out of scope (upstream limitation).

Gaps (the road to durable-backbone status):

- ⚠ Phase 4 binding work in progress — event-catalog DurableTransport
  resolves to this service, but Phase 4.2–4.6 items above are still open.
- ⚠ Single-node only. Multi-node coordination is no longer Raft-based;
  future cluster design (if revisited) will be DDB-backed and is not yet
  scoped.
- ⚠ No WAL persistence — messages live in memory + DDB-backed stores when
  configured (`storage_*` env). Phase 3.
- ✅ Cross-DC replication HTTP control plane shipped 2026-05-30
  (commit `094383e`, hub#1011). `src/services/CrossDCReplication.ts`
  (367 LOC) was re-introduced from scratch on top of
  distributed-core's `CrossDCReplicator` primitive — option B per
  blocker #26 resolution (handoff #346). The original 10a465e
  deletion is now historical: the rebuilt wrapper owns the
  per-pair lifecycle (initialize / start / stop / status / lag)
  that the `/admin/replication/{start,stop,status}` admin routes
  call into, plus the `REPLICATION_PAIRS` config parser. Data plane
  wiring (queue-mutation → ChangeFeed) deliberately out of scope
  for this iteration — see Phase 3 detail below.

## Phases

### Phase 1: HTTP API + Service Foundation ✅ COMPLETE

**Goal:** TypeScript/Node.js message queue service with SQS-compliant semantics
and distributed-core integration.

**Deliverables (shipped):**
- TypeScript project with Express HTTP server.
- Core queue operations: send, receive, delete, visibility timeout, DLQ, FIFO.
- Consumer groups with partition assignment and offset management.
- React 18 admin dashboard.
- CLI tools.
- distributed-core integration for queue primitives.
- 80%+ test coverage.

### Phase 2: Clustering + Multi-Node Coordination — RETIRED LOCALLY 2026-05-17

**Status:** Local cluster surface retired by message-queue. The original
phase aimed to operate a Raft cluster within message-queue using
distributed-core's `RaftStateMachineBase` / `MultiRaftCoordinator` /
`RaftEntityRegistry`. That work was scoped out — **not because the
upstream library removed Raft** (it didn't; Raft remains intact at
`distributed-core@v0.38.1` and is in production use by
`managed-nosql-store@v0.12.0`), but because:

- The 21 failing cluster integration tests (cluster-formation, failover,
  consumer-groups, request-forwarding) were carrying real correctness
  debt with no clean path to single-node analogues (triage in commit
  `833f78c`).
- The platform-primitives audit
  (`.agent/PLATFORM-PRIMITIVES-2026-05-13.md`) argued for DDB-backed
  leases (`LeasedKVLock` against a linearizable store) over Raft for
  singleton-leader work — sibling service LVS hit a real split-brain
  bug with the CRDT/lease-over-gossip shape.
- The active roadmap focus (Phase 4 event-catalog binding, Phase 5
  ops excellence) doesn't require a self-hosted Raft cluster.

Downstream cleanup commits: `38be83a` (forwardingMiddleware,
PriorityQueueInstance), `a6e465a` (broken cluster admin routes, `mq
cluster` CLI), `0dced75` (admin UI cluster-topology), `26f172c`
(admin UI replication-status). The orphaned cluster test suites were
`describe.skip()`'d, not deleted.

**Correction (2026-05-18):** Prior versions of this document cited
`distributed-core` commit `cd260cf` ("drop Raft layer entirely") as the
trigger. That commit does not exist in `distributed-core`'s history;
the upstream-removal narrative was wrong. Raft is fully present in
distributed-core today (`src/cluster/raft/`, exported from
`src/index.ts:470-499`). The local retirement stands on its own
merits, but the rationale recorded here is now accurate.

Future multi-node coordination, if revisited, will likely **not**
re-introduce a self-managed Raft cluster in message-queue — see Phase 3
for the managed-nosql-store substrate option.

### Phase 3: Production Hardening (planned)

**Goal:** Durable persistence, cross-DC replication, advanced
observability, performance benchmarks. Required for M2 platform
milestone.

**Canonical substrate: `managed-nosql-store` (decided 2026-05-18,
STATE.md D2).** Phase 3 commits to `managed-nosql-store@v0.12.0+` as
the durability backend. The five existing `Ddb*Store.ts` files
(`DdbMessageStore`, `DdbLeaseStore`, `DdbDlqStore`,
`DdbConsumerOffsetStore`, `DdbQueueMetadataStore`) use
`@aws-sdk/client-dynamodb` and point at managed-nosql-store via
`DYNAMODB_ENDPOINT=http://mns:8000` — **zero application changes**.
managed-nosql-store handles Raft consensus, leader election, WAL
persistence, and snapshots transparently. AWS DynamoDB remains a
**fallback** via the same code path (drop the env var) — zero
lock-in to managed-nosql-store, but the canonical platform answer
is one. Rationale: drives managed-nosql-store maturity through real
consumer load; eliminates a permanent two-backend test matrix; aligns
message-queue with the platform's self-hosted-primitives trajectory
(distributed-core, managed-nosql-store, service-runtime).

**Deliverables:**
- [ ] Smoke test the `Ddb*Store` suite against a local
  `managed-nosql-store` container (Sprint 4, ~1 day).
- [x] **Cross-DC replication HTTP control plane** shipped 2026-05-30
  (commit `094383e`, hub#1011). Blocker #26 resolved via handoff #346
  (option B — restore wrapper, build admin control plane on top).
  Service wrapper `src/services/CrossDCReplication.ts` (367 LOC) was
  rebuilt from scratch on top of distributed-core's `CrossDCReplicator`
  primitive (DC antientropy module). Implementation follows the
  2026-05-19 design (option C — hybrid config + HTTP control):
  - Deployment-time: `REPLICATION_PAIRS` JSON env var holds an array
    of `{source_cluster_id, target_cluster_id, target_base_url,
    queues, policy, auth_token?}`. Parsed in `src/config.ts`
    (`parseReplicationPairs`, covered by `2340660`).
  - Boot-time: `src/server/app.ts` instantiates a
    `Map<"source:target", CrossDCReplicationService>` from config
    (initialized but not started; idempotent across pod restarts).
  - Runtime: three admin routes —
    `POST /api/v1/admin/replication/start { source_cluster_id, target_cluster_id }`,
    `POST /api/v1/admin/replication/stop` (same body),
    `GET /api/v1/admin/replication/status` (optional source/target
    query; returns `{active, policy, queues, lag_ms,
    last_mutation_at, stats}` per pair). Direct HTTP-handler unit
    coverage in commit `d9849a7`.
  - Auth: `authManager.requireAdminPermission()` on all three.
  - Audit: start/stop emit AuditLog entries (P5.4 producer pattern).
  - **Out of scope for this iteration:** data-plane wiring
    (queue-mutation → ChangeFeed). The wrapper constructs the DC
    replicator with an empty `sourceFeeds` list so start/stop
    semantics are exercised but no payload actually flows. Lifting
    that scope into a Phase 3 follow-on once the queue-mutation
    event surface stabilizes.
- [ ] Advanced observability (full OpenTelemetry tracing of message
  lifecycle, custom Grafana dashboards).
- [ ] Performance benchmarks (10k+ msgs/sec per node sustained against
  the chosen durable backend).
- [ ] Chaos testing battery (node failures, network partitions, slow
  disk) — leverage managed-nosql-store's chaos harness if adopted.
- [ ] K8s Helm chart polish (NetworkPolicy, PodDisruptionBudget,
  ServiceMonitor — partially shipped, see `helm/message-queue/templates/`).
- [ ] SLA monitoring + alerting (queue depth, DLQ rate, p99 latency).

**Exit criteria for Phase 3:**
- 10k msgs/sec sustained for 1 hour with zero loss against the chosen
  durable backend.
- Crash + restart → no message loss (DDB-backed stores hydrate on
  startup; verified by `DurableBackedBatchedQueue` tests).
- Cross-DC replication lag <1s under normal load.

### Phase 4: Event-Catalog Binding + Schema-Aware Queues (added 2026-05-13)

**Goal:** message-queue queues are declared via event-catalog
`EventDeclaration.queue` field; queue configuration (FIFO, retention,
visibility, partition key, DLQ policy) is derived from the declaration.
Closes the "convention vs. contract" gap.

Depends on event-catalog Phase E3 (`queue`, `retention`, `fifo`, `partitionKey`,
`dlqAfterAttempts` fields on `EventDeclaration`).

- [x] **P4.1 — Idempotent `PUT /api/v1/queues/{name}`.** Today `POST` creates
  or 409s. Add PUT semantics: if not exists, create with given config; if
  exists with matching config, 200 noop; if exists with conflicting config,
  409 with diff. Shipped (see hub task #51 / `src/api/routes.ts:61-93` +
  `test/integration/idempotent-put.test.ts`).
- [x] **P4.2 — Declarable schema (advisory).** Shipped commit
  `7a765e0`. Inline schemas (PUT `/queues/:name/schema` or
  `QueueConfiguration.message_schema`) default to advisory: stored
  for inspection / future DLQ enrichment but not enforced on send.
  Opt-in enforcement via `?enforce=true` query on PUT or
  `message_schema_enforce: true` on the queue config.
  GET response extended to `{ schema, enforce }`. Behavior change:
  prior code that PUT a schema expecting auto-rejection must now
  pass `?enforce=true`. Full coverage in
  `test/integration/schema-advisory.test.ts` (10 cases).
- [x] **P4.3 — DLQ entries carry origin event declaration.** Shipped
  commit `e9913b5`. When a producer sends with `event_name` (+
  optional `schema_version`), MQ stamps them onto the envelope's
  system_attributes and surfaces `eventDeclaration: { name, version? }`
  on any resulting DlqRecord. Wired through both single send and
  batch send; persists via DdbDlqStore (`evtName` / `evtVersion`
  attrs, omitted when absent). Full integration test coverage in
  `test/integration/dlq-event-declaration.test.ts`.
- [x] **P4.4 — Redrive contract for event-catalog. MQ side shipped;
  event-catalog declined adoption 2026-05-28 (handoff #302).** MQ
  ships `Idempotency-Key` on `POST /api/v1/queues/:name/redrive`
  (commit `dadf0b1`). event-catalog's DLQ replay re-publishes via
  `durable.publish()` (`src/server/routes.ts:1293-1324`,
  `:1339-1351`) with `metadata.id = entry.id` for producer-side
  dedupe — they do not move messages between MQ queues, so
  `/redrive` (which moves N entries from DLQ back to the source
  queue) does not model their flow. **Scope of D1 ("single
  authoritative redrive surface") therefore applies to direct MQ
  admin callers only**, not to consumers whose replay is a
  re-enqueue from their own DLQ store. Trigger to revisit: only if
  EC ever moves messages between MQ queues. R5 closed.
- [x] **P4.5 — `MESSAGE_QUEUE_URL` health probe.** Shipped commit
  `bfb52a3`. event-catalog's `DurableTransport.connect()`
  (`src/client/durable.ts:109`) calls `${MESSAGE_QUEUE_URL}/health`.
  Contract: 2xx healthy, 503 degraded/unhealthy; cluster shape
  documented in `docs/event-catalog-binding.md`.
- [~] **P4.6 — Documentation cross-link.** **Half done** (verified
  2026-05-18). MQ side shipped `docs/event-catalog-binding.md`
  (commit `bfb52a3`). event-catalog's `docs/architecture.md`
  mentions message-queue 7 times but does not link to or cite the
  binding doc. Reverse-link still owed by event-catalog.

**Exit criteria for Phase 4:**
- event-catalog can declare a queue with `EventDeclaration.queue = 'social-posts'`
  and the queue auto-provisions with the declared retention/FIFO/etc.
- event-catalog's admin UI DLQ browser successfully redrives entries via
  message-queue.
- No discrepancy between declared queue config and actual queue config in
  any environment.

### Phase 5: Operational Excellence (planned, M2 follow-on)

**Goal:** message-queue is production-quality enough that platform-api's
ingest engine can use it as authoritative source-of-truth without operator
hand-holding.

- [x] **P5.1 — Quotas enforcement (per-client).** Shipped commit
  `34d9b9f`. Operator surface: `PUT/GET/DELETE /api/v1/admin/quotas/:clientId`
  + `GET /api/v1/admin/quotas` list + `mq quotas {list|get|set|delete}`
  CLI + Prometheus `mq_quota_throttled_total{client_id,direction}`
  counter at `/metrics`. **Per-queue rate limits remain out of
  scope** — upstream `distributed-core/InMemoryQuotaManager` models
  quotas per-identity only. File upstream request if/when a
  per-queue need surfaces.
- [x] **P5.2 — Operator CLI: `mq admin stats`.** Single command shows queue
  counts, message counts, DLQ counts, and recent rebalances. Shipped (see
  hub task #47 / `src/cli/commands/admin.ts`). Leader/follower state was
  dropped from scope alongside the Raft removal.
- [~] **P5.3 — Backpressure protocol. MQ side SHIPPED commit
  `66de7f6`; event-catalog consumer-side queued.** When queue depth
  exceeds `backpressure_threshold`, MQ now rejects sends with HTTP
  429 + `Retry-After` header + structured body. Counter
  `mq_backpressure_emitted_total{queue}` exposed at `/metrics`.
  Wire shape: `QueueConfiguration.backpressure_threshold` (depth
  at/above which 429 fires; default 0 = disabled) +
  `backpressure_retry_after_seconds` (default 5).
  **Remaining:** event-catalog's `DurableTransport.publish()` must
  parse Retry-After and back off with jittered retry — handoff drafted
  in `.agent/EVENT-CATALOG-HANDOFFS-2026-05-18.md` (Handoff 3).
  Until that ships, platform-api's outbox-drainer remains exposed to
  the silent-DLQ cascade documented in R6.
- [x] **P5.4 — Audit log durability.** Shipped commit `adcad98`.
  `AuditLog` now delegates to a pluggable `AuditStore`
  (`InMemoryAuditStore` default; `DdbAuditStore` for durable
  prod). First real producer wired: quota admin routes emit
  `quota:set` / `quota:clear` entries with old/new values. Read
  via `GET /api/v1/admin/audit?limit=N&offset=M`. Producer wire-up
  for the rest of the admin surface (ACLs, queue lifecycle, schema,
  redrive) deferred — pattern is established, add incrementally
  as audit use cases come online.
- [x] **P5.5 — WebSocket admin updates (cross-pod fan-out). Shipped
  commit `e5392d4` (hub#1015, 2026-05-30) — option (a) Redis pub/sub.**
  `WebSocketService` now optionally wires a `RedisFanoutAdapter`
  (`src/messaging/RedisFanoutAdapter.ts`) when `REDIS_URL` is set.
  On a local `message-available` emit it publishes to
  `mq:ws:queue:<queueName>`; peer pods subscribed to that channel
  wake their local `pollQueue` and push the message to their own
  WS subscribers (payloads stay in the shared backing store, never
  in Redis — Redis only carries the "go look" notification).
  Behavior is fully opt-in: `REDIS_URL` unset ⇒ adapter is never
  constructed and WebSocketService runs in pure in-process mode
  (unchanged behavior). Two-pod smoke test lives at
  `test/integration/ws-redis-fanout.test.ts`, gated behind
  `MQ_FANOUT_SMOKE=true` and the `--profile fanout` block in
  `docker-compose.smoke.yml`. Options (b) peer-message API and
  (c) sticky-session affinity remain on the table if Redis
  becomes operationally unwelcome — the adapter is the only
  coupling point, swap-able under the same `WebSocketServiceOptions.fanout`
  contract.

## Decisions made

| Decision | Why | When |
|---|---|---|
| SQS-compatible semantics (not Kafka, not RabbitMQ) | Familiar mental model; existing tooling | Pre-existing |
| Byte-pass-through payload (no schema enforcement) | Schema is event-catalog's job, not queue's | Pre-existing (verified 2026-05-13) |
| distributed-core for clustering primitives | Don't reinvent Raft; coordinated maturity | Pre-existing |
| `MESSAGE_QUEUE_URL` is the contract for callers | Allows local-dev / staging / prod environments without code changes | Pre-existing |
| Event-catalog Phase E3 introduces declarable queue config | Source-of-truth lives in event-catalog, not message-queue | 2026-05-13 audit |
| Cluster mode experimental until Phase 2 exit criteria met | Honesty in operator docs prevents bad production deploys | This roadmap |

## Risks

- **R1: distributed-core pin drift.** Pin in `package.json` is currently
  `github:connorhoehn/distributed-core#distributed-core-v0.38.1` (migrated
  from SHA pin to semver tag in commit `5cf93da`; pin reconciles in
  `0b07d9d`, `7c1b55b`, and `7019041`). Other consumers may float `#main`;
  reconcile before any new cross-repo binding ships. **Mitigation:** keep
  the pin on a tagged release; bump in tandem with verified non-breaking
  releases via the dispatched-task workflow.
- **R2: Resolved 2026-05-17 (rationale corrected 2026-05-18).** Phase 2
  cluster mode was retired locally by message-queue. The previously
  recorded reason ("upstream distributed-core dropped Raft in commit
  `cd260cf`") was incorrect — Raft is intact in distributed-core and
  in production use by managed-nosql-store. The correct rationale is
  in the Phase 2 section: failing-test debt + platform-primitives
  guidance toward DDB-backed leases. No active race-condition risk
  from the retired surface.
- **R5: Closed 2026-05-28 (handoff #302).** Originally resolved
  2026-05-18 in favor of consolidating on MQ's `/redrive` (STATE.md
  D1 → option a). event-catalog reviewed and declined: their replay
  re-publishes via `durable.publish()` with `metadata.id` dedupe and
  never moves messages between MQ queues, so `/redrive` is the wrong
  primitive for them. D1's "single authoritative redrive surface"
  scope narrowed to direct MQ admin callers. No further EC
  consumer-side work expected; the producer-side `metadata.id`
  dedupe is the canonical safeguard for batch-replay crash-and-retry
  on the EC path.
- **R6: Platform-api backpressure cascade (raised 2026-05-18, dup of
  R4 with added urgency).** platform-api outbox-drainer has no 429
  handling. P5.3 must ship on **both** sides (MQ emits 429+Retry-After;
  event-catalog DurableTransport honors them) before platform-api
  Phase P4 (source-of-truth flip) can ship without risking silent
  DLQ explosion under load.
- **R3: P4.5 health-probe contract gets blurred.** event-catalog might want
  more detailed health info (per-queue depth, leader/follower state).
  **Mitigation:** keep `/health` simple (200/503); add `/health/detailed`
  if event-catalog needs it.
- **R4: P5.3 backpressure cascades.** If message-queue 429s and event-catalog
  retries naively, can cause a cascade. **Mitigation:** event-catalog uses
  distributed-core's `RetryManager` with exponential backoff + jitter; verify
  in P5.3 integration test.

## Out of scope

- Cloud deployments (AWS SQS replacement is not a goal; bridging to AWS SQS
  is interesting but not on this roadmap).
- Production data operations (no IaC apply, no manual prod surgery).
- Kafka log-compaction semantics. Message-queue is queue-shaped, not log-shaped.
- Application-layer pub/sub fan-out (event broadcast between application
  services). That's Redis pub/sub via event-catalog SignalTransport.
  Note: P5.5 (shipped 2026-05-30) introduced a narrow Redis pub/sub
  internal to MQ for cross-pod WebSocket wake-ups only — payloads
  remain in the shared queue store and the channel carries no
  application-visible events.
- Schema validation at the queue layer. event-catalog owns that.

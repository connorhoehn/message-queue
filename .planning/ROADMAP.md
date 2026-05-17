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
- ✅ `distributed-core` integration (pinned `#v0.20.0`): `InMemoryBatchedQueue`,
  `InMemoryDedupStore`, `InMemoryDelayedStore`, `InMemoryDeadLetterQueue`,
  `HashPlacement`, `InMemoryQuotaManager`, `InMemorySchemaRegistry`,
  `JsonSchemaValidator`. (`Cluster` / `RaftStateMachineBase` /
  `MultiRaftCoordinator` were used by the retired Phase 2 cluster path
  and are no longer imported.)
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
- 🔄 Advisory per-queue JSON Schema declaration (P4.2).
- 🔄 DLQ entries carry origin `EventDeclaration` reference (P4.3).
- 🔄 Redrive contract honors idempotency keys (P4.4).
- 🔄 Quotas user-facing surface (P5.1 — `InMemoryQuotaManager` wired; not
  yet contracted).

Gaps (the road to durable-backbone status):

- ⚠ Phase 4 binding work in progress — event-catalog DurableTransport
  resolves to this service, but Phase 4.2–4.6 items above are still open.
- ⚠ Single-node only. Multi-node coordination is no longer Raft-based;
  future cluster design (if revisited) will be DDB-backed and is not yet
  scoped.
- ⚠ No WAL persistence — messages live in memory + DDB-backed stores when
  configured (`storage_*` env). Phase 3.
- ⚠ Cross-DC replication exists as a service primitive
  (`src/services/CrossDCReplication.ts`) with its own test suite, but the
  HTTP wire-up for cluster-mode triggering was retired alongside the Raft
  removal. A standalone replication harness or operator-driven trigger
  remains a Phase 3 item.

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

### Phase 2: Clustering + Multi-Node Coordination — OBSOLETED 2026-05-17

**Status:** Removed. The Raft cluster layer this phase was built on was
dropped from `distributed-core` (commit `cd260cf` — "drop Raft layer
entirely; payloads + leases + metadata now in DDB"), and the downstream
cleanup in this repo landed in commits `38be83a` / `a6e465a` / `0dced75`
/ `26f172c`. The deliverables originally listed here (Raft entity
registry, RaftConsumerGroup, request forwarding, cluster integration
test suite) no longer exist on `main`.

Future multi-node coordination, if revisited, will be planned fresh
once the event-catalog binding (Phase 4) stabilizes — likely DDB-backed
ownership rather than Raft. This section is preserved for archaeology.

### Phase 3: Production Hardening (planned)

**Goal:** WAL persistence, cross-DC replication, advanced observability,
performance benchmarks. Required for M2 platform milestone.

**Deliverables:**
- [ ] WAL persistence with Raft snapshots (durability across restart).
- [ ] Cross-DC replication via distributed-core's `CrossDCReplicator`.
- [ ] Advanced observability (full OpenTelemetry tracing of message lifecycle,
  custom Grafana dashboards).
- [ ] Performance benchmarks (10k+ msgs/sec per node sustained).
- [ ] Chaos testing battery (node failures, network partitions, slow disk).
- [ ] K8s Helm chart polish (NetworkPolicy, PodDisruptionBudget, ServiceMonitor).
- [ ] SLA monitoring + alerting (queue depth, DLQ rate, p99 latency).

**Exit criteria for Phase 3:**
- 10k msgs/sec sustained for 1 hour with zero loss.
- Node failure → no message loss; client reconnects to new leader within
  5 seconds.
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
- [ ] **P4.2 — Declarable schema (advisory).** message-queue stays
  byte-pass-through, but each queue can carry an *advisory* JSON Schema for
  audit / DLQ inspection use cases. Schema is stored as metadata; not enforced
  at send. Operators can opt into enforcement via per-queue setting.
- [ ] **P4.3 — DLQ entries carry origin event declaration.** When a message
  goes to DLQ, store a reference to the `EventDeclaration` (name + version)
  so the event-catalog admin UI's DLQ browser can render the schema next
  to the payload.
- [ ] **P4.4 — Redrive contract for event-catalog.** event-catalog's DLQ
  browser will call `POST /api/v1/queues/{name}/redrive` with idempotency
  keys. Verify the existing endpoint accepts and honors them.
- [ ] **P4.5 — `MESSAGE_QUEUE_URL` health probe.** event-catalog needs to
  detect when message-queue is unreachable and degrade gracefully (queue
  the publish locally, retry). Expose a stable `/health` endpoint shape
  (already exists, just contract it).
- [ ] **P4.6 — Documentation cross-link.** `docs/event-catalog-binding.md`
  explains the contract between the two services. Cross-link from
  event-catalog's `docs/architecture.md`.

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

- [ ] **P5.1 — Quotas enforcement.** Per-queue and per-client send/receive
  rate limits, with Prometheus metrics for throttling events.
- [x] **P5.2 — Operator CLI: `mq admin stats`.** Single command shows queue
  counts, message counts, DLQ counts, and recent rebalances. Shipped (see
  hub task #47 / `src/cli/commands/admin.ts`). Leader/follower state was
  dropped from scope alongside the Raft removal.
- [ ] **P5.3 — Backpressure protocol.** When queue depth exceeds threshold,
  reject sends with 429 + Retry-After. event-catalog's publish path must
  handle and retry.
- [ ] **P5.4 — Audit log durability.** Today AuditLog is in-process; persist
  to durable storage so audit survives crash.
- [ ] **P5.5 — WebSocket admin updates.** Today WebSocketService pushes
  real-time updates to admin UI. Validate cross-pod fan-out works in cluster
  mode.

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
  `github:connorhoehn/distributed-core#v0.20.0` (bumped from v0.19.6 in
  task #767, commit `41d399b`). Other consumers may float `#main`;
  reconcile before any new cross-repo binding ships. **Mitigation:** keep
  the pin on a tagged release; bump in tandem with verified non-breaking
  releases via the dispatched-task workflow.
- **R2: Resolved 2026-05-17.** Phase 2 cluster mode was retired wholesale
  rather than fixed in place; the formerly-failing cluster integration
  test suites no longer exist. No active race-condition risk from the
  retired surface.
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
- Pub/sub fan-out. That's Redis pub/sub via event-catalog SignalTransport.
- Schema validation at the queue layer. event-catalog owns that.

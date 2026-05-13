# message-queue Roadmap

> Updated 2026-05-13 after the 6-project platform audit established the
> M1–M4 platform milestones. Phase 1/2/3 framing preserved from prior draft;
> Phase 4 (event-catalog binding) added.

## Charter (one paragraph)

A TypeScript/Node.js SQS-compatible message queue service. Byte-pass-through
durable transport — no schema validation at the queue layer (event-catalog
owns schemas; message-queue owns delivery). Single-node Phase 1 shipped;
multi-node Raft clustering Phase 2 in flight; production hardening +
event-catalog integration in Phase 3/4.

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
- ✅ CLI tool (`event-catalog` bin).
- ✅ distributed-core integration: `InMemoryBatchedQueue`, `InMemoryDedupStore`,
  `InMemoryDelayedStore`, `InMemoryDeadLetterQueue`, `Cluster`, `RaftStateMachineBase`,
  `MultiRaftCoordinator`, `HashPlacement`, `InMemoryQuotaManager`.
- ✅ 79 test files (unit + integration + e2e Playwright + chaos + property + stress).
- ✅ OpenTelemetry tracing, Prometheus metrics, pino structured logs.
- ✅ Tiltfile + Helm chart for K8s StatefulSet deployment.

In flight (Phase 2):

- 🔄 Raft cluster coordination (queue ownership via consensus).
- 🔄 RaftConsumerGroup for replicated consumer-group offsets.
- 🔄 DNS-based seed discovery for K8s.
- 🔄 14/34 cluster integration test suites failing (timing + queue routing
  bugs being addressed).
- 🔄 Graceful shutdown with partition handoff (in progress).

Gaps (the road to durable-backbone status):

- ⚠ No event-catalog binding. Per-queue config (FIFO, retention, visibility,
  partition key) is set at queue-create time but is not derived from schema
  declarations. Event-catalog Phase E3 introduces declarable per-queue config;
  message-queue needs to accept it.
- ⚠ Cluster mode is experimental; single-node deployment is the production
  recommendation today.
- ⚠ No WAL persistence — messages live in memory + Raft log. Phase 3.
- ⚠ Cross-DC replication not active (CrossDCReplicator referenced but stubbed).
  Phase 3.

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

### Phase 2: Clustering + Multi-Node Coordination 🔄 IN PROGRESS

**Goal:** Extend single-node service to multi-node cluster with Raft consensus
and distributed queue ownership.

**Status:** ~70% complete; test stabilization ongoing.

**Deliverables:**
- [x] Raft entity registry for distributed queue ownership.
- [x] Consistent hashing for queue-to-node assignment.
- [x] Request forwarding to owner nodes.
- [x] Cluster-aware consumer groups (RaftConsumerGroup).
- [x] DNS-based seed discovery for K8s StatefulSets.
- [ ] Health/readiness probes (in progress).
- [ ] Graceful shutdown with partition handoff (in progress).
- [ ] Cluster integration tests stabilized (14/34 currently failing).
- [ ] Production-grade shutdown and partition migration.

**Exit criteria for Phase 2:**
- All cluster integration tests passing.
- Chaos test: kill a node mid-operation, verify zero message loss.
- Documented runbook for cluster bootstrap, scaling up/down, recovery.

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

- [ ] **P4.1 — Idempotent `PUT /api/v1/queues/{name}`.** Today `POST` creates
  or 409s. Add PUT semantics: if not exists, create with given config; if
  exists with matching config, 200 noop; if exists with conflicting config,
  409 with diff.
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
- [ ] **P5.2 — Operator CLI: `mq admin stats`.** Single command shows queue
  counts, message counts, DLQ counts, leader/follower state, recent rebalances.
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

- **R1: distributed-core pin drift.** Pin in package.json is
  `github:connorhoehn/distributed-core#v0.14.0` (per `.agent/CONSTITUTION.md`),
  but gateway pins `#v0.14.2` and others float `#main`. Phase 2 work uses
  `MultiRaftCoordinator`, `RaftStateMachineBase`, `InMemoryDedupStore` —
  all subject to deprecation cull. **Mitigation:** bump pin to current
  release tag (v0.14.2 or later) before Phase 4 ships.
- **R2: Phase 2 cluster mode might surface deadlocks at scale.** 14/34
  failing integration tests suggest unresolved race conditions. **Mitigation:**
  don't ship Phase 4 until Phase 2 exit criteria met.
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

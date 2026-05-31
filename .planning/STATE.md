# Project State

## Current Phase

**Phase 4: Event-Catalog Binding + Phase 5: Operational Excellence**

**Status:** ACTIVE — Phase 1 shipped; Phase 2 (self-managed Raft
clustering) retired locally (upstream Raft still alive in
distributed-core / managed-nosql-store; see Phase 2 section below for
the corrected rationale); Phase 4 prep partially landed; Phase 5
observability work partially landed.

## Phase 1 Status: COMPLETE

Phase 1 delivered:
- TypeScript/Node.js HTTP API with SQS-compatible semantics on `:3000`.
- Core queue operations: send, receive, delete, visibility timeout, DLQ, FIFO.
- Consumer groups with partition assignment and offset management.
- CLI tools (`mq` bin) and React admin UI (`:5179`).
- `distributed-core` integration for queue primitives (pinned `#distributed-core-v0.38.1`).
- 80%+ test coverage. Full jest run: 86 suites green.

## Phase 2 Status: RETIRED LOCALLY (2026-05-17, rationale corrected 2026-05-18)

Phase 2's original goal (multi-node Raft clustering operated *inside*
message-queue) was scoped out. The local cluster surface was removed
in commits `38be83a` / `a6e465a` / `0dced75` / `26f172c` (orphaned
scaffolding, broken cluster routes, admin UI cluster-topology page,
admin UI replication-status page). Cluster integration test suites
were `describe.skip()`'d with `TODO(wave3-mq-5)` markers (commit
`833f78c`); the source remains for archaeology.

**Correction (2026-05-18):** Prior versions claimed `distributed-core`
removed the Raft layer in commit `cd260cf`. That commit does not exist;
Raft is intact in distributed-core (`v0.38.1`, exported from
`src/cluster/raft/` and `src/index.ts:470-499`) and is in production
use by `managed-nosql-store@v0.12.0`. The local retirement was driven
by failing-test debt and the platform-primitives audit's preference
for DDB-backed leases over self-managed consensus — not by an upstream
removal. See `.planning/ROADMAP.md` Phase 2 for the full rationale.

Future multi-node coordination, if revisited, will not re-introduce
a self-managed Raft cluster in message-queue. The likely substrate is
`managed-nosql-store` as the DDB-wire backend for the existing
`Ddb*Store.ts` files — see ROADMAP Phase 3.

## Next Milestone

**Finish Phase 4 (event-catalog binding):**
- P4.1 idempotent `PUT /api/v1/queues/{name}` (shipped — see task #51).
- P4.2 declarable advisory JSON Schema per queue (shipped commit
  `7a765e0`; advisory-by-default + opt-in enforcement via
  `?enforce=true` query or `message_schema_enforce: true` config flag).
- P4.3 DLQ entries carry origin `EventDeclaration` reference (shipped
  commit `e9913b5`; eventDeclaration field on DlqRecord, plumbed
  through send + batch-send + DdbDlqStore).
- P4.4 redrive contract honors idempotency keys (MQ side shipped —
  see task #893, commit `dadf0b1`; event-catalog declined adoption
  2026-05-28 via handoff #302: their DLQ replay re-publishes via
  `durable.publish()` with `metadata.id = entry.id` for producer-side
  dedupe, NOT a `/redrive` call. Trigger to revisit: only if EC ever
  begins moving messages between MQ queues. R5 closed).
- P4.5 stable `/health` contract for event-catalog probe (shipped —
  see task #882, commit `bfb52a3`; event-catalog wired at
  `src/client/durable.ts:109`).
- P4.6 `docs/event-catalog-binding.md` cross-link (MQ side shipped —
  task #882, commit `bfb52a3`; event-catalog `docs/architecture.md`
  reverse-link still owed by event-catalog).

**Finish Phase 5 (operational excellence):**
- P5.1 per-client quotas user-facing surface (shipped commit
  `34d9b9f`; metric + single-fetch endpoint + `mq quotas` CLI;
  per-queue rate limits out of scope — upstream limitation).
- P5.2 operator CLI `mq admin stats` (shipped — see task #47).
- P5.3 backpressure protocol with 429 + Retry-After (MQ side shipped
  commit `66de7f6`; `mq_backpressure_emitted_total{queue}` counter
  live; event-catalog DurableTransport consumer-side queued in
  Handoff 3; ROADMAP R6 still open pending consumer adoption).
- P5.4 audit log durable persistence (shipped commit `adcad98`;
  pluggable AuditStore + InMemory/Ddb impls; first producer wired
  on quota admin routes; GET /admin/audit read endpoint).
- P5.5 WebSocket admin updates cross-pod fan-out (shipped 2026-05-30
  commit `e5392d4`, hub#1015 — option A Redis pub/sub; `REDIS_URL`
  opt-in, unset → current in-process behavior).

## Recent Progress (Last 7 days, 2026-05-10 → 2026-05-17)

- 2026-05-28: Bumped `distributed-core` pin v0.37.2 → v0.38.1 (commit
  `7019041`). v0.38.0 pruned `@deprecated` symbols (`ChaosInjector`,
  `DiagnosticTool`, `GeographicGossip`, `backup/*`, `SharedStateManager`,
  `SignedPubSubManager`) and dropped `./testing` + `./dist/*` subpath
  exports; v0.38.1 ships complete `dist/esm/chunk-*.js` artifacts so
  `github:` install resolves cleanly. No imports affected.
- Bumped `distributed-core` pin v0.19.6 → v0.20.0 (colon-form Cluster
  events; no source changes required).
- Removed orphaned Raft scaffolding (`forwardingMiddleware`,
  `PriorityQueueInstance`, broken cluster admin routes, `mq cluster`
  CLI subcommand, admin UI cluster-topology + replication-status pages).
- Added FIFO ordering property tests (`fast-check`) — caught and fixed
  two real races in `QueueInstance` (group-lock snapshot + post-delete
  unlock).
- Added integration tests for DLQ redrive `max_messages` cap.
- Added QueueInstance edge-case tests (purge concurrency, retention vs
  in-flight, concurrent visibility timeout).
- Added Prometheus counters `mq_dlq_routed_total{queue,reason}` and
  `mq_consumer_group_rebalance_total{group}`.
- Added structured context (`queueName`, `messageId`, `consumerGroup`)
  to remaining `logger.error()` sites.
- Added `mq admin stats [--queue=NAME]` CLI command.
- Added `docs/benchmarks/batched-queue-baseline.md` reference baseline
  for `InMemoryBatchedQueue` send/receive throughput.

## Sprint 4 (Phase 3 production hardening) — landed 2026-05-19

Six surfaces shipped in parallel:
- Observability — Grafana panels + Prometheus alerts for backpressure /
  quota / DLQ counters (commit immediately follows the metric ships).
- D2 smoke — env-gated `managed-nosql-store` lifecycle test +
  isolated `docker-compose.smoke.yml` + operator runbook. Default-skip
  verified. No `src/` changes (premise: zero code change for backend
  swap).
- Helm polish — security context (non-root uid 10001, read-only
  rootfs, drop ALL caps), liveness/readiness/startup split,
  topologySpreadConstraints, soft podAntiAffinity, NOTES rewrite.
  `helm lint` clean for base / 3-node / 5-node value sets.
- Benchmark — `test/benchmarks/throughput.bench.ts` (skipped unless
  `BENCH_RUN=true`). 5-second smoke on M3 Max memory backend:
  1002 TPS achieved, end-to-end p99=6ms, loss=0.
- OTel — `mq.queue.send`, `send_batch`, `receive`, `delete_message`,
  `mq.dlq.route` spans in QueueInstance with semantic attributes;
  no regressions in 40 unit tests.
- Chaos — 9-test single-node battery covering storage failure,
  long-poll abort, shutdown-mid-send. All pass <10s each.

Cross-DC HTTP wire-up shipped 2026-05-30 (Sprint 5, commit
`094383e`, hub#1011). `CrossDCReplicationService` rebuilt on top
of distributed-core's `CrossDCReplicator` primitive; admin routes
`/admin/replication/{start,stop,status}` behind admin-permission
guard with P5.4-pattern audit logs. Data-plane wiring
(queue-mutation → ChangeFeed) deferred to a Phase 3 follow-on.
See ROADMAP Phase 3 for the full spec.

## Active Blockers

None currently.

## Resolved Decisions (2026-05-18)

All three resolved in favor of strengthening MQ's durable-backbone
position. Long-term-growth logic: consolidate authority for MQ-owned
concerns (redrive, durability backend, contract evolution) rather
than fragmenting them.

- **D1 → wire event-catalog to MQ's `/redrive`.** Single authoritative
  redrive surface for the platform; every future consumer (platform-api
  admin, pipeline-worker admin, ops CLI) compounds on the same audit +
  idempotency + observability story. Handoff to event-catalog tracked
  in Sprint 1.
- **D2 → managed-nosql-store as canonical durability backend.**
  Phase 3 commits to managed-nosql-store cluster for prod durability.
  AWS DynamoDB remains a fallback via the same code path
  (`DYNAMODB_ENDPOINT` swap on the `Ddb*Store.ts` files) — zero
  lock-in, but the canonical answer is one. Drives managed-nosql-store
  maturity through real consumer load; eliminates "test against two
  backends forever" overhead.
- **D3 → MQ ships P5.3 first; event-catalog follows on its own
  timeline.** Establishes the pattern: MQ defines contracts, consumers
  adapt. 429+Retry-After is additive (consumers that don't honor it
  still work, just less gracefully) — no coupled-change overhead
  required. Handoff to event-catalog tracked in Sprint 2.

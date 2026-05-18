# Project State

## Current Phase

**Phase 4: Event-Catalog Binding + Phase 5: Operational Excellence**

**Status:** ACTIVE — Phase 1 shipped; Phase 2 (Raft clustering) pivoted
away from and removed; Phase 4 prep partially landed; Phase 5
observability work partially landed.

## Phase 1 Status: COMPLETE

Phase 1 delivered:
- TypeScript/Node.js HTTP API with SQS-compatible semantics on `:3000`.
- Core queue operations: send, receive, delete, visibility timeout, DLQ, FIFO.
- Consumer groups with partition assignment and offset management.
- CLI tools (`mq` bin) and React admin UI (`:5179`).
- `distributed-core` integration for queue primitives (pinned `#v0.20.0`).
- 80%+ test coverage. Full jest run: 86 suites green.

## Phase 2 Status: OBSOLETED (2026-05-17)

Phase 2's original goal (multi-node Raft clustering) was abandoned. The
Raft cluster layer was removed wholesale in `distributed-core` commit
`cd260cf` ("drop Raft layer entirely; payloads + leases + metadata now in
DDB"), and this repo's downstream cleanup landed in commits
`38be83a` / `a6e465a` / `0dced75` / `26f172c` (orphaned scaffolding,
broken cluster routes, admin UI cluster-topology page, admin UI
replication-status page). Cluster integration test suites referenced by
prior planning no longer exist; their absence is by design, not bug.

Future multi-node coordination, if revisited, will be planned fresh
once the event-catalog binding (Phase 4) stabilizes — likely as DDB-
backed ownership rather than Raft.

## Next Milestone

**Finish Phase 4 (event-catalog binding):**
- P4.1 idempotent `PUT /api/v1/queues/{name}` (shipped — see task #51).
- P4.2 declarable advisory JSON Schema per queue (not yet started).
- P4.3 DLQ entries carry origin `EventDeclaration` reference (not yet started).
- P4.4 redrive contract honors idempotency keys (shipped — see task #893).
- P4.5 stable `/health` contract for event-catalog probe (shipped — see task #882, commit `bfb52a3`).
- P4.6 `docs/event-catalog-binding.md` cross-link (shipped — see task #882, commit `bfb52a3`).

**Finish Phase 5 (operational excellence):**
- P5.1 per-queue / per-client quotas (`InMemoryQuotaManager` wired; surface not yet user-facing).
- P5.2 operator CLI `mq admin stats` (shipped — see task #47).
- P5.3 backpressure protocol with 429 + Retry-After (not yet started).
- P5.4 audit log durable persistence (not yet started).
- P5.5 WebSocket admin updates fan-out validation (single-node only today).

## Recent Progress (Last 7 days, 2026-05-10 → 2026-05-17)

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

## Active Blockers

None currently.

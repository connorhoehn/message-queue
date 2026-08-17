# Constitution: message-queue

## agent-hub retired (2026-08-16)

This repo was previously coordinated through `agent-hub`. That system was
retired on 2026-08-16: the server is gone, the MCP registration removed, and
`~/.agent-hub` (task database, handoffs, blockers) deleted. Do not look for
hub tasks, do not attempt to register/heartbeat, and do not call
`mcp__agent-hub__*` tools — they no longer exist. `hub#<id>` references in
docs and commit history are historical breadcrumbs, not live tickets.
Current state and open work live in this repo (constitution/roadmap/CHANGELOG).

> Living document. Operator-edits override; agent-proposed edits go via
> handoff to operator (don't silent-commit). Workers re-read on every
> `/clear`. This is the north star when no task is dispatched.

## Mission

Build a production-grade SQS-compatible message queue service in TypeScript,
integrated with `distributed-core` for multi-node coordination. Current focus:
stabilize single-node HTTP API and prepare for multi-node clustering (Phase 2).

## Scope

**This project IS:**
- A TypeScript/Node.js service implementing SQS-compatible message queue semantics.
- An HTTP REST API with CLI and React admin UI for queue management.
- Integrated with `distributed-core` for distributed state coordination
  across multiple nodes (Phase 2).
- Focused on correctness, test coverage, and operator visibility.

**This project IS NOT:**
- A fork or extension of distributed-core — use it as a dependency.
- A place to reimplement primitives that distributed-core already exports.
- A cloud deployment target — no IaC apply, no production data.

## Hard rules — non-negotiable, in addition to worker-template.md

1. **NEVER run cloud apply.** Includes (non-exhaustive):
   - `cdk deploy` / `cdk destroy` / `cdk bootstrap`
   - `aws ... create / update / delete / put / sync` (read-only
     `describe / list / get` is fine for diagnostics)
   - `terraform apply` / `terraform destroy`
   - `kubectl apply` / `kubectl delete` / `helm install` / `helm upgrade`
   - `gcloud ... deploy` / `az ... create`
   - `npm run deploy` / `npm run destroy` / equivalent shell scripts.
   You may *write* IaC, *run synth/plan*, *run unit tests*. You may NOT
   execute apply.
2. **NEVER alter production data** even via "dev" tooling.
3. **No new secrets in code or commits.** Existing secret-management
   patterns may be extended; new credentials go in env or SSM.
4. The "no AWS deploys" hard rule already in worker-template.md
   applies fully — these are amplifications.

## Tech stack

- **Language**: TypeScript (Node.js)
- **Distributed state**: distributed-core for multi-node coordination
- **HTTP Server**: Express
- **Admin UI**: React + Vite
- **Testing**: Jest (unit + integration tests)
- **Build**: TypeScript compiler
- **Linting**: ESLint, Prettier

## Platform context (added 2026-05-13)

message-queue is the **durable backbone (M2 platform milestone)** of the
6-project platform. Every durable platform event ends up here. The four
platform milestones are documented in audit memory at
`~/.claude/projects/-Users-connorhoehn-Projects-websocket-gateway/memory/platform-milestones-m1-m4.md`.

Consumer relationships:
- `event-catalog`'s `DurableTransport` HTTP-calls this service.
- `platform-api`'s outbox-drainer publishes durable events here.
- Future: platform-api ingest source-of-truth flips here (M2 follow-on).
- Future: pipeline-worker consumes from here (M4).

**Phase 4** of `.planning/ROADMAP.md` adds the event-catalog binding —
queues will be declarable via `EventDeclaration.queue`; queue config
(FIFO, retention, etc.) derives from the schema declaration.

## Current phase

**Phase 1: HTTP API + Service Foundation (COMPLETE)**

Core TypeScript message queue service with HTTP API, SQS-compliant
semantics (send, receive, delete, visibility timeout, DLQ, FIFO),
consumer groups, CLI, and React admin UI. Integrated with distributed-core
for queue primitives. 80%+ test coverage.

**Phase 2: Clustering + Multi-Node Coordination (IN PROGRESS, ~70%)**

Extend single-node service to multi-node cluster with Raft consensus,
distributed queue ownership, partition migration, health/readiness probes,
graceful shutdown. 14/34 cluster integration test suites currently failing
(timing + queue routing).

**Phase 3: Production Hardening (planned)**

Cross-DC replication, WAL persistence, K8s deployment manifests,
performance benchmarks (10k msgs/sec sustained), chaos testing, SLA monitoring.

**Phase 4: Event-Catalog Binding (planned, added 2026-05-13)**

Queue declarations bound to event-catalog `EventDeclaration.queue` field.
Idempotent PUT for queue creation; advisory schemas; DLQ entries carry
EventDeclaration reference; redrive contract for event-catalog admin UI.

**Phase 5: Operational Excellence (planned)**

Quotas enforcement, operator CLI stats, backpressure protocol, audit log
durability, cluster-mode WebSocket admin updates.

## Self-driven backlog (Ranked)

### P1 — Test coverage gaps

1. **Add missing unit tests for QueueInstance edge cases** (~80 LOC)
   Pick this if: QueueInstance.ts has branches without test coverage.
   Deliverable: Tests for purge rate limiting, concurrent visibility timeout changes, receipt handle edge cases.

2. **Add property-based tests for FIFO ordering invariants** (~120 LOC)
   Pick this if: No property tests exist for FIFO guarantees.
   Deliverable: fast-check tests verifying ordering within message groups, dedup window behavior.

3. **Add integration tests for DLQ redrive with rate limits** (~60 LOC)
   Pick this if: Redrive rate limiting not covered by integration tests.
   Deliverable: Tests for max_messages enforcement, source queue validation.

### P2 — Observability + operator tooling

4. **Add structured error context to all logger calls** (~100 LOC)
   Pick this if: Many logger.error() calls lack context fields (queueName, messageId, etc.).
   Deliverable: All error logs include structured context for filtering/alerting.

5. **Add CLI command for queue statistics and health checks** (~90 LOC)
   Pick this if: No CLI command exists for "admin stats".
   Deliverable: `npx tsx src/cli/index.ts admin stats` shows queue counts, message counts, DLQ stats.

6. **Add metrics for DLQ routing and consumer group rebalances** (~70 LOC)
   Pick this if: No Prometheus metrics track DLQ moves or rebalance events.
   Deliverable: Counters for messages_sent_to_dlq, consumer_group_rebalances.

### P3 — Phase 2 prep (clustering foundation)

7. **Document distributed-core Raft primitives usage** (~80 LOC docs)
   Pick this if: No doc explains how to wire RaftEntityRegistry for distributed queues.
   Deliverable: docs/clustering.md with Raft integration plan, ownership model.

8. **Add integration test for multi-queue concurrent operations** (~100 LOC)
   Pick this if: No test covers concurrent send/receive across multiple queues.
   Deliverable: Stress test with 10 queues, 100 messages each, verifying no cross-queue interference.

9. **Benchmark throughput for BatchedQueue operations** (~90 LOC)
   Pick this if: No benchmark exists for enqueueBatch/leaseBatch performance.
   Deliverable: test/benchmarks/batched-queue.test.ts with ops/sec metrics.

10. **Add E2E test for admin UI queue lifecycle** (~120 LOC)
    Pick this if: No Playwright test covers create queue → send → receive → delete in UI.
    Deliverable: src/admin/e2e/queue-lifecycle.spec.ts with full UI flow.

## User-facing framing

- **Developer**: engineer integrating the TypeScript queue service via HTTP API or CLI.
- **Operator**: person managing deployed queue services, monitoring metrics, troubleshooting incidents.

Frame `User impact:` summaries in the right persona for the change.

## Good-enhancement criteria

A self-driven task is worth claiming if it satisfies AT LEAST ONE of:
- Closes a `.planning/` follow-up older than 2 weeks.
- Removes a documented techdebt item.
- Adds tests for a code path with thin coverage.
- Hardens a recently-shipped feature.
- Improves operator visibility (logs, metrics, dev CLI ergonomics).

A self-driven task is **NOT** worth claiming if it:
- Adds an exported symbol with no consumer.
- Refactors a green code path with no measured benefit.
- Touches IaC without a corresponding user-facing reason.
- Spends >200 LOC across implementation. Larger => raise a blocker
  for operator scope review.

## Daily cap

**Default: up to 30 self-driven tasks per UTC day per agent session.**
Override file: `$AGENT_HUB_ROOT/.budget-message-queue` (integer)
supersedes the default when present. Read every `/clear`.

Anthropic weekly limit handled separately via `.cooldown_until`.

## Constitution review cadence

After every 5 self-driven `task.done` events, re-read this file +
the last 5 done summaries. Propose edits via handoff to orchestrator —
never silent-commit constitution changes.

## Cross-repo contracts

`distributed-core` is a sibling agent-hub repo at
`/Users/connorhoehn/Projects/distributed-core`. Current pin (verified
2026-05-18): `"distributed-core": "github:connorhoehn/distributed-core#v0.20.0"`
(bumped from v0.14.0 in task #767, commit `41d399b`). Cross-repo
integration uses git-published artifacts only per worker-template.md
rules — no filesystem coupling. **Note:** sibling `managed-nosql-store`
currently pins `v0.19.3` — reconcile before any cross-repo durability
binding ships.

## Kill-switch

If `$AGENT_HUB_ROOT/.no_self_driven` exists, do NOT enter the
self-generation step. Only execute dispatched work. Idle when the
dispatched queue is empty.

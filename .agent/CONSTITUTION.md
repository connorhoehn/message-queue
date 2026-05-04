# Constitution: message-queue

> Living document. Operator-edits override; agent-proposed edits go via
> handoff to operator (don't silent-commit). Workers re-read on every
> `/clear`. This is the north star when no task is dispatched.

## Mission

Build a production-grade SQS-compatible message queue service in
TypeScript/Node.js, backed by `distributed-core` for clustering,
consensus, and queue primitives. Includes an HTTP REST API, React
admin dashboard, CLI tools, and comprehensive observability.

## Scope

**This project IS:**
- A standalone Node.js service wrapping `distributed-core` queue primitives
  (BatchedQueue, ConsumerGroup, DLQ, Subscriber, etc.) into a full
  SQS-compatible message queue product.
- A TypeScript monorepo with: core service, HTTP API server, React admin
  UI, CLI tools, and a comprehensive test suite.
- A consumer of `distributed-core` via npm git pin
  (`github:connorhoehn/distributed-core#v0.14.0`).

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

- **Language**: TypeScript 5.x, strict mode
- **Runtime**: Node.js ≥ 20
- **Backend**: distributed-core v0.14+ (queue primitives, Raft, clustering)
- **HTTP framework**: Express.js (lightweight, well-known)
- **Admin UI**: React 18 + Vite (same stack as agent-hub dashboard)
- **Testing**: Jest (matches distributed-core's test framework)
- **Build**: TypeScript compiler, Vite for admin UI
- **Linting**: ESLint + Prettier

## Current phase

**Phase 1: Service Foundation + HTTP API**

### Phase north-star

A running Node.js service that exposes SQS-compatible HTTP endpoints
(CreateQueue, SendMessage, ReceiveMessage, DeleteMessage, etc.) backed
by distributed-core's queue primitives, with basic health checks and
structured logging. Operator can create queues, send/receive messages,
and inspect state via REST API.

### Exit criteria

- `npm start` launches a working HTTP server on configurable port
- Core SQS actions work: CreateQueue, DeleteQueue, SendMessage,
  SendMessageBatch, ReceiveMessage, DeleteMessage, ChangeMessageVisibility
- Consumer groups functional (join, heartbeat, leave)
- DLQ routing works with configurable max receive count
- FIFO queue support with message group IDs
- Delay queues work (scheduled delivery)
- Health check + readiness endpoints
- Structured JSON logging via pino
- Prometheus /metrics endpoint
- Unit tests for all core service methods
- Integration tests for HTTP API
- Admin CLI for basic operations

**Phase 2: React Admin Dashboard**

Admin UI for queue management, message inspection, DLQ redrive,
consumer group monitoring, and real-time metrics visualization.

**Phase 3: Advanced Features + Hardening**

Multi-node clustering, cross-DC replication, quota management,
message replay, comprehensive E2E tests, performance benchmarks.

## Self-driven backlog

See hub tasks (owner_agent=message-queue). The backlog is filed
as ~100 hub tasks spanning Phases 1-3, prioritized P1 through P3.

## User-facing framing

- **End-user**: developers using the queue API to send/receive messages.
- **Operator**: person managing the queue service, monitoring health,
  inspecting DLQs, scaling consumer groups.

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
`/Users/connor.hoehn/projects/distributed-core`. Pin via npm git URL:
`"distributed-core": "github:connorhoehn/distributed-core#v0.14.0"`.
Cross-repo integration uses git-published artifacts only per
worker-template.md rules — no filesystem coupling.

## Kill-switch

If `$AGENT_HUB_ROOT/.no_self_driven` exists, do NOT enter the
self-generation step. Only execute dispatched work. Idle when the
dispatched queue is empty.

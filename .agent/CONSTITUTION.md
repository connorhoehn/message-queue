# Constitution: message-queue

> Living document. Operator-edits override; agent-proposed edits go via
> handoff to operator (don't silent-commit). Workers re-read on every
> `/clear`. This is the north star when no task is dispatched.

## Mission

Build a production-grade SQS-compatible message queue library in Rust,
integrated with `distributed-core` for multi-node coordination. Phase 1
focuses on core library with queue semantics (send, receive, delete,
visibility timeout, DLQ, FIFO). HTTP server and React admin UI in Phase 2.

## Scope

**This project IS:**
- A Rust library implementing SQS-compatible message queue semantics.
- Integrated with `distributed-core` for distributed state coordination
  across multiple nodes.
- Focused on correctness, performance, and distributed guarantees.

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

- **Language**: Rust (edition 2021)
- **Distributed state**: distributed-core for multi-node coordination
- **Testing**: cargo test, property-based tests with proptest
- **Build**: Cargo
- **Linting**: clippy, rustfmt

## Current phase

**Phase 1: Foundation — Rust + Core Integration**

### Phase north-star

Rust-based message queue library with SQS-compliant semantics (send,
receive, delete, visibility timeout, DLQ, FIFO) integrated with
distributed-core for multi-node coordination. Core library stable; no
UI or HTTP server yet.

### Exit criteria

- Rust project configured (Cargo.toml, linting, test framework)
- Core primitives: Queue, Message, VisibilityTimeout implemented
- Integration with distributed-core for distributed state
- Unit tests green (≥80% coverage on core paths)
- No npm packaging, HTTP server, or React admin yet — Phase 2

Duration estimate: 15-25 self-driven tasks (~3-4k LOC for core library)

**Phase 2: HTTP Server + React Admin UI**

HTTP REST API wrapping core library, React dashboard for queue
management, message inspection, DLQ redrive, consumer group monitoring.

**Phase 3: SQS Protocol Layer**

Full AWS SQS API compatibility, boto3 client support, advanced
features (message replay, quota management, cross-DC replication).

## Self-driven backlog (Ranked)

### P1 — Critical path

1. **Bootstrap Rust project structure** (~40 LOC)
   Pick this if: No Cargo.toml exists.
   Deliverable: Cargo.toml, clippy, cargo test, Rust .gitignore.

2. **Define core message types + in-memory queue stub** (~120 LOC)
   Pick this if: No src/queue.rs or src/message.rs exists.
   Deliverable: Queue, Message, MessageId types; in-memory send/receive/delete; unit tests.

3. **Integrate distributed-core for cross-node state** (~180 LOC, split if needed)
   Pick this if: Queue is in-memory only; no distributed-core dep.
   Deliverable: Depend on distributed-core; use state-sync for queue metadata; multi-node tests.

### P2 — Core semantics

4. **Implement visibility timeout** (~100 LOC)
5. **Implement dead-letter queue (DLQ)** (~90 LOC)
6. **Implement FIFO ordering** (~140 LOC)

### P3 — Operator visibility

7. **Add structured logging (tracing crate)** (~60 LOC)
8. **Add metrics (prometheus)** (~80 LOC)
9. **Property-based tests for queue invariants** (~120 LOC)
10. **Benchmarks for send/receive throughput** (~70 LOC)

## User-facing framing

- **End-user**: developers integrating the Rust queue library.
- **Operator**: person managing deployed queue services (Phase 2+).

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

# message-queue — agent context

TypeScript/Node.js SQS-compatible message queue. Byte-pass-through durable
transport — no schema enforcement at the queue layer (event-catalog owns
schemas; message-queue owns delivery). Library + service hybrid; standalone
HTTP service on `:3000`, admin UI on `:5179`, CLI as `mq` bin.

**Read `.agent/CONSTITUTION.md` first** — agent's north star and backlog
priorities. Read `.planning/ROADMAP.md` for Phase 1–5 progression
(Phase 4 binds message-queue into event-catalog's M1/M2 platform milestones).

## Platform position

message-queue is the **durable backbone (M2 platform milestone)** of the
6-project platform. Every durable event ends up here:

- `event-catalog`'s `DurableTransport` resolves to message-queue via
  `MESSAGE_QUEUE_URL`. **URL convention:** `MESSAGE_QUEUE_URL` is the
  bare origin (e.g. `http://host:3000`); the `/api/v1` prefix lives in
  the consumer's route paths, not in the env var. Consumer code
  composes URLs as `${MESSAGE_QUEUE_URL}/api/v1/queues/{name}` for
  queue ops, and `${MESSAGE_QUEUE_URL}/health` etc. for root-mounted
  paths. This keeps operators out of versioning churn — when a future
  v2 ships, consumers bump their pinned dep and the path constant
  changes; deployments don't.
- `platform-api`'s outbox-drainer drains the DDB outbox into message-queue.
- Future: `platform-api` ingest source-of-truth flips here (platform-api
  Phase P4).
- Future: `pipeline-worker` consumes pipeline events from here (platform-api
  Phase P6 / M4).

The full 6-project platform target topology is in audit memory at
`~/.claude/projects/-Users-connorhoehn-Projects-websocket-gateway/memory/platform-target-topology.md`.

## Workflow conventions

- **Solo project, no PRs.** Stage, commit, push to `main` directly.
- **No destructive ops without explicit ask.**
- **TypeScript strict mode.** Jest for tests; coverage 80%+ target.
- **No cloud apply.** Per `.agent/CONSTITUTION.md` hard rules.

## Local dev

```bash
npm run dev              # tsx watch on src/server/index.ts
docker compose up        # single-node + admin UI
```

Service listens on `PORT` (default `3000`). Single-node only post-Raft
retirement; `docker-compose.cluster.yml` was removed in commit `96de34b`
along with the rest of the Raft-era cluster scaffolding.

## Dependencies

- **`distributed-core`** — pinned to v0.48.0 via the full SHA
  `github:connorhoehn/distributed-core#077d7594cc412e3153ace47ce0f0b4be60df84d5`
  (bumped from the v0.39.0 SHA `93e891f9d21a5ae3` in hub#1297 to unblock
  hub#1243 — adds `scheduleRetry` / `computeBackoffDelay` from DC commit
  `4d8315ca`, needed for the WebhookManager retry-math alignment per DC
  handoff #344). Upstream HEAD is past the v0.40.0 package.json marker
  but has no v0.41.0 tag yet; reconcile back to a semver tag once the
  upstream publishes one. Subpath exports actively used
  by `src/`: root, `/messaging-queue`, `/replication`, `/transport`. Imports today
  (grep'd from `src/`):
    - Root `distributed-core`: types `Cluster`, `TracingBootstrap`,
      `RetryOptions`; values `assertRequiredInProd`, `parseEnvNumber`,
      `PeriodicSweep`, `scheduleRetry`, `startTracing`, `withSpan`,
      `withTimeout`, `OperationTimeoutError`.
      (`isProduction` was dropped when the logger adopted service-runtime
      in commit `d7b86bb` — see below.)
    - `distributed-core/messaging-queue`: types `Envelope`,
      `BatchedQueue`, `QuotaLimits`, `Schema`, `SchemaHandle`; values
      `InMemoryBatchedQueue`, `InMemoryQuotaManager`,
      `InMemorySchemaRegistry`, `JsonSchemaValidator`.
    - `distributed-core/replication`: imported by three files in `src/`
      (grep it before moving the pin).
    - `distributed-core/transport`: values `attachWsHeartbeat`,
      `wsSend`, `attachWsErrorHandler`.
  Post-Raft retirement the queue substrate is purely in-memory primitives
  (`InMemoryBatchedQueue` family); DLQ / dedup / delayed / consumer-group
  / cross-DC primitives are no longer wired through distributed-core —
  see Phase 2 obsoleted notes in `.planning/ROADMAP.md`.
  Drift hazard: managed-nosql-store pins `v0.19.3`; reconcile if/when a
  managed-nosql-store adoption path opens for message-queue durability
  (ROADMAP Phase 3).

- **`@connorhoehn/service-runtime`** — pinned to v0.3.1 via SHA
  `github:connorhoehn/service-runtime#ca365e8` (added in commit
  `d7b86bb`, 2026-05-30, hub#1010 partial adoption). Currently provides
  the `createLogger` baseline used by `src/logger.ts`; the logger then
  wraps via Proxy to keep OTEL `trace_id` / `span_id` / `trace_flags`
  enrichment that service-runtime doesn't ship natively. Every log line
  now starts `{ service: "message-queue", ... }`, matching gateway /
  platform-api / pipeline-worker. **Not** adopted: `makeHealthHandler`
  (rejected — integration contract test + event-catalog binding doc
  lock the existing single-key `{ status: "healthy" }` body);
  `requireServiceAuthRawHttp` (not applicable — MQ's `AuthManager`
  is a queue-ACL surface, not service-to-service HMAC).

- **`managed-nosql-store`** (sibling repo at
  `/Users/connorhoehn/Projects/managed-nosql-store`, **not a dependency
  today**) — self-hosted DDB-wire-compatible NoSQL store v0.12.0 built
  on distributed-core's Raft. Candidate substrate for message-queue's
  Phase 3 durability story; `Ddb*Store.ts` files can point at it via
  `DYNAMODB_ENDPOINT` with zero code changes. Smoke harness for the
  gated DDB integration suite ships at `scripts/test-ddb-integration.sh`
  (added in commit `375f538`, hub#1014).

## In-flight work — Phase 3 + Phase 5 (May 2026)

Active hub tasks expected to land before the next v0.3.x cut:

- **hub#1013** (P3) — Backpressure consumer-side: wrap MQ's outbound
  HTTP (webhook fan-out, internal admin clients) with DC's
  `RetryManager` so 429+Retry-After responses are honored. Not yet
  started — `grep RetryManager src/` returns nothing as of
  2026-05-31. See also handoff #344 from distributed-core which
  offers a related `scheduleRetry()` helper that lands the
  deferred-retry-math half of this work; tracked as hub batches
  #1243 (WebhookManager) + #1244 (CrossDCReplication).

Recently shipped (v0.2.2 + post-v0.2.2 metrics + cross-DC surface):

- **hub#1011** (P2) — Cross-DC replication HTTP control plane shipped
  2026-05-30 (commit `094383e`). `CrossDCReplicationService` rebuilt
  from scratch on top of DC's `CrossDCReplicator` primitive (option B
  per blocker #26 / handoff #346). Three admin routes
  (`/admin/replication/{start,stop,status}`) behind
  `authManager.requireAdminPermission()` with P5.4-pattern audit
  emissions; `REPLICATION_PAIRS` JSON env var parsed in
  `parseReplicationPairs` (commit `2340660`). Data-plane wiring
  (ChangeFeed) deliberately deferred — wrapper uses empty
  `sourceFeeds` list. Direct HTTP-handler unit coverage in `d9849a7`.
- **hub#1015** (P3) — WebSocket admin fan-out via Redis pub/sub
  shipped 2026-05-30 (commit `e5392d4`). Option A from the ROADMAP
  design block; `REDIS_URL` opt-in, unset → current in-process behavior.
- `mq_websocket_subscribers{queue}` gauge + admin UI panel (`b65db6b`,
  hub#1016).
- `mq_message_processing_duration_ms` histogram (12 buckets, 1ms..10s)
  + Grafana p50/p95/p99 panel (`5ef2dfc`, hub#1012). Wall-clock
  receive→delete latency observed end-to-end via `receivedAtMs` stamp
  on the in-memory `ReceiptHandleEntry` — no wire/protocol change.

## agent-hub retired (2026-08-16)

This repo was previously coordinated through `agent-hub`. That system was
retired on 2026-08-16: the server is gone, the MCP registration removed, and
`~/.agent-hub` (task database, handoffs, blockers) deleted. Do not look for
hub tasks, do not attempt to register/heartbeat, and do not call
`mcp__agent-hub__*` tools — they no longer exist. `hub#<id>` references in
docs and commit history are historical breadcrumbs, not live tickets.
Current state and open work live in this repo (constitution/roadmap/CHANGELOG).
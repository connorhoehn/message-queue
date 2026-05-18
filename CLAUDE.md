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
docker compose -f docker-compose.cluster.yml up   # 3-node cluster (membership + hash placement; no Raft consensus locally)
```

Service listens on `PORT` (default `3000`). Cluster mode requires
`CLUSTER_ENABLED=true` + `SEED_NODES`.

## Dependencies

- **`distributed-core`** — pinned to `#v0.20.0` (bumped from v0.14.0 in
  task #767, commit `41d399b`). Imports today: `Cluster`, `HashPlacement`,
  `InMemoryBatchedQueue`, `BatchedQueue`, `Envelope`, `BatchLease`,
  `InMemoryDedupStore`, `DedupStore`, `InMemoryDelayedStore`,
  `DelayedStore`, `DelayedSweeper`, `InMemoryDeadLetterQueue`,
  `DeadLetterQueue`, `InMemoryConsumerGroup`, `OffsetStore`,
  `InMemorySchemaRegistry`, `JsonSchemaValidator`, `InMemoryQuotaManager`,
  `CrossDCReplicator`, `InMemoryCrossDCCursorStore`.
  Raft primitives (`RaftStateMachineBase`, `MultiRaftCoordinator`,
  `RaftEntityRegistry`) are **still exported by distributed-core** but
  message-queue no longer imports them — see Phase 2 obsoleted notes in
  `.planning/ROADMAP.md`.
  Drift hazard: managed-nosql-store pins `v0.19.3`; reconcile if/when a
  managed-nosql-store adoption path opens for message-queue durability
  (ROADMAP Phase 3).

- **`managed-nosql-store`** (sibling repo at
  `/Users/connorhoehn/Projects/managed-nosql-store`, **not a dependency
  today**) — self-hosted DDB-wire-compatible NoSQL store v0.12.0 built
  on distributed-core's Raft. Candidate substrate for message-queue's
  Phase 3 durability story; `Ddb*Store.ts` files can point at it via
  `DYNAMODB_ENDPOINT` with zero code changes.

## Hub coordination

Registered with `agent-hub` as the agent named `message-queue` (role `infra`).
Open tasks at `agent-hub status tasks` or the dashboard at
http://127.0.0.1:8765/.

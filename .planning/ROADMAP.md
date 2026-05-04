# Roadmap: message-queue

## Phase 1: Service Foundation + HTTP API (current)
Node.js/TypeScript service wrapping distributed-core queue primitives.
Express HTTP API with SQS-compatible endpoints. CLI tools. Full test suite.
~67 tasks, P1 priority.

## Phase 2: React Admin Dashboard + Operational Tooling
Admin UI for queue management, message inspection, DLQ redrive,
consumer group monitoring. Auth, quotas, pause/resume, Docker.
~22 tasks, P2 priority.

## Phase 3: Advanced Features + Hardening
Multi-node clustering, Raft durability, cross-DC replication,
message replay, WebSocket push, benchmarks, OpenAPI docs.
~10 tasks, P3 priority.

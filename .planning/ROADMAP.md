# Project Roadmap

## Phase 1: Foundation — Rust + Core Integration

**Goal:** Rust-based message queue library with SQS-compliant semantics integrated with distributed-core.

**Duration:** 15-25 tasks (~3-4k LOC)

**Deliverables:**
- Rust project configured (Cargo.toml, linting, test framework)
- Core primitives: Queue, Message, VisibilityTimeout
- Integration with distributed-core for distributed state
- Unit tests green (≥80% coverage on core paths)

**Out of scope:** HTTP server, React admin UI, npm packaging

---

## Phase 2: HTTP Server + React Admin UI

**Goal:** HTTP REST API wrapping core library, React dashboard for queue management.

**Deliverables:**
- HTTP server exposing SQS-compatible REST endpoints
- React 18 admin dashboard for queue management
- Message inspection, DLQ redrive, consumer group monitoring
- CLI tools for operator tasks

---

## Phase 3: SQS Protocol Layer

**Goal:** Full AWS SQS API compatibility with advanced features.

**Deliverables:**
- Full AWS SQS API compatibility
- boto3 client support
- Advanced features: message replay, quota management, cross-DC replication
- Performance benchmarks and E2E test suite

---

## Out of Scope

Per worker-template.md hard rules:
- Cloud deployments (AWS, GCP, Azure, Kubernetes)
- Production data operations
- IaC apply commands

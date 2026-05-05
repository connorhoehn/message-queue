# Project Roadmap

## Phase 1: HTTP API + Service Foundation ✓ COMPLETE

**Goal:** TypeScript/Node.js message queue service with SQS-compliant semantics and distributed-core integration.

**Status:** Shipped

**Deliverables (completed):**
- TypeScript project with Express HTTP server
- Core queue operations: send, receive, delete, visibility timeout, DLQ, FIFO
- Consumer groups with partition assignment and offset management
- React 18 admin dashboard for queue management
- CLI tools for queue operations and admin tasks
- distributed-core integration for queue primitives
- 80%+ test coverage (unit + integration tests)

---

## Phase 2: Clustering + Multi-Node Coordination 🔄 IN PROGRESS

**Goal:** Extend single-node service to multi-node cluster with Raft consensus and distributed queue ownership.

**Status:** Preparing — cluster integration 70% complete; test stabilization ongoing

**Deliverables:**
- Raft entity registry for distributed queue ownership ✓
- Consistent hashing for queue-to-node assignment ✓
- Request forwarding to owner nodes ✓
- Cluster-aware consumer groups (RaftConsumerGroup) ✓
- DNS-based seed discovery for K8s StatefulSets ✓
- Health/readiness probes (in progress)
- Graceful shutdown with partition handoff (in progress)
- Cluster integration tests (14/34 suites failing, fixing)

**Next up:**
- Stabilize cluster tests (Raft leader election timing, queue routing)
- Cluster load testing and chaos engineering
- Production-grade shutdown and partition migration

---

## Phase 3: Production Hardening

**Goal:** Cross-DC replication, persistence, observability, and performance optimization.

**Deliverables:**
- Cross-DC replication via distributed-core
- WAL persistence with Raft snapshots
- Advanced observability (tracing, metrics, dashboard)
- Performance benchmarks (10k+ msgs/sec per node)
- Chaos testing (node failures, network partitions)
- K8s Helm charts and deployment manifests
- SLA monitoring and alerting

---

## Out of Scope

Per worker-template.md hard rules:
- Cloud deployments (AWS, GCP, Azure, Kubernetes)
- Production data operations
- IaC apply commands

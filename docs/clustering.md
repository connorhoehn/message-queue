# Clustering Architecture

This document describes how the message queue service operates in a multi-node
cluster using primitives from `distributed-core`.

## Overview

The message queue uses a **distributed ownership model** where:
- Each queue is assigned to a single **owner node** via consistent hashing
- Queue operations are replicated across nodes using **Raft consensus**
- Clients can send requests to **any node**, which transparently forwards to the owner
- Leader election ensures queue operations maintain strong consistency

## Core Components

### 1. Raft Entity Registry

Queues are registered as Raft entities in `distributed-core`'s `RaftEntityRegistry`.
This provides:
- **Consensus-based queue ownership**: Queue metadata and operations are committed through Raft
- **Automatic failover**: When a leader fails, followers elect a new leader within 1-3 seconds
- **State replication**: Queue state is replicated across `REPLICATION_FACTOR` nodes (default: 3)

Configuration in `ClusterManager.ts`:
```typescript
registry: {
  type: 'raft',
  raftConfig: {
    dataDir: RAFT_DATA_DIR,           // Persistent storage for Raft log
    snapshotThreshold: 1000,          // Snapshot after 1000 log entries
    timerConfig: {
      electionTimeoutMinMs: 1000,     // Min time before election
      electionTimeoutMaxMs: 3000,     // Max time before election
      heartbeatIntervalMs: 100,       // Leader heartbeat frequency
    },
  },
}
```

### 2. HashPlacement — Queue-to-Node Assignment

`distributed-core`'s `HashPlacement` uses consistent hashing to assign queues to nodes:
- **Virtual nodes**: Each physical node gets 100 virtual nodes on the hash ring
- **Minimal rebalancing**: When nodes join/leave, only affected ranges migrate
- **Deterministic routing**: All nodes agree on queue ownership via the same hash function

Queue ownership is claimed when a queue is created:
```typescript
await cluster.router.claim(queue_name);
```

The router checks local ownership:
```typescript
cluster.router.isLocal(queue_name);  // Returns true if this node owns the queue
```

### 3. Request Forwarding (PeerMessaging)

When a request arrives at a non-owner node, it's transparently forwarded to the owner
via `distributed-core`'s `PeerMessaging`:

```typescript
await cluster.router.handleOrForward(
  queueName,
  'sendMessage',
  requestPayload,
  localHandler
);
```

The forwarding middleware (`forwardingMiddleware.ts`) intercepts HTTP requests and:
1. Checks if the current node owns the target queue
2. If not, looks up the owner node via `getQueueOwner(queueName)`
3. Forwards the request using `executeOrForward()`
4. Returns the owner's response to the client

**Benefits**:
- Clients don't need to track queue ownership
- Location-transparent API — send to any node's `/api/v1/queues/{name}/messages`
- No client-side routing logic required

### 4. Leader Election

For each queue, Raft elects a **leader node** that processes write operations:
- **Writes** (send, delete, visibility changes) go through the leader
- **Reads** (receive, inspect) can be served by followers with bounded staleness

Leadership is managed automatically by the Raft protocol:
- Leader sends heartbeats every 100ms
- If a follower doesn't receive a heartbeat within 1-3 seconds, it triggers an election
- New leader elected within one election timeout

### 5. DNS-Based Seed Discovery

In Kubernetes StatefulSet deployments, nodes discover each other via DNS:

**Helm ConfigMap** sets `SEED_NODES` to pod FQDNs:
```
SEED_NODES=mq-message-queue-0.mq-message-queue-headless:9090,mq-message-queue-1.mq-message-queue-headless:9090
```

`ClusterManager` resolves these with exponential backoff (5 retries, 500ms-8s intervals)
to handle the common case where pods start before their DNS entries are available.

See `src/services/DNSResolver.ts` for retry logic.

## Configuration Reference

All cluster settings are configured via environment variables. Set `CLUSTER_ENABLED=true`
to enable multi-node mode.

| Variable | Default | Description |
|----------|---------|-------------|
| `CLUSTER_ENABLED` | `false` | Master switch for clustering. Must be `true` for multi-node. |
| `NODE_ID` | `node-{timestamp}` | Unique node identifier. Use K8s `POD_NAME` in production. |
| `SEED_NODES` | `[]` | Comma-separated list of `host:port` for bootstrap. |
| `CLUSTER_BASE_PORT` | `9090` | Port for Raft/gossip communication. |
| `CLUSTER_TRANSPORT` | `tcp` | Transport layer: `tcp` or `ws` (WebSocket). |
| `RAFT_DATA_DIR` | `./data/raft` | Directory for Raft log and snapshots. Mount a PVC here. |
| `RAFT_SNAPSHOT_THRESHOLD` | `1000` | Log entries before triggering a snapshot. |
| `REPLICATION_FACTOR` | `3` | Number of replicas per queue. |

## Request Flow

### Send Message (Write Operation)

1. Client sends POST `/api/v1/queues/my-queue/messages` to **Node A**
2. Forwarding middleware checks: does Node A own `my-queue`?
   - **Yes**: Execute locally, return response
   - **No**: Look up owner (Node B), forward via PeerMessaging
3. Owner Node B receives forwarded request
4. Node B (as Raft leader for `my-queue`) proposes the operation to Raft
5. Raft replicates to majority (≥2 of 3 nodes)
6. Once committed, Node B applies the message to its local `BatchedQueue`
7. Node B returns response → Node A → Client

### Receive Message (Read Operation)

1. Client sends POST `/api/v1/queues/my-queue/receive` to **Node C**
2. Forwarding middleware checks ownership
3. If Node C is not the owner, forwards to owner Node D
4. Node D leases messages from its local `BatchedQueue` (bounded staleness allowed)
5. Returns messages with receipt handles → Node C → Client

## Failover Behavior

### Leader Failure

When a Raft leader crashes:
1. Followers detect missing heartbeats within 1-3 seconds
2. Followers initiate election, vote for new leader
3. New leader elected, takes over queue ownership
4. In-flight operations that didn't reach consensus are retried by clients (5xx errors)
5. Committed operations survive (replicated to majority)

### Node Join

When a new node joins:
1. Node resolves seed nodes and joins gossip ring
2. Raft groups add the new node as a learner (non-voting replica)
3. Once caught up, promoted to full voter
4. Hash ring rebalances: some queues migrate to the new node
5. Clients automatically discover new ownership via forwarding

### Node Leave (Graceful)

When a node is shutting down (SIGTERM):
1. Server stops accepting new connections (`/ready` returns 503)
2. In-flight requests complete within `SHUTDOWN_TIMEOUT_MS` (default 30s)
3. Raft leadership transferred to another node
4. Node calls `cluster.stop()` to notify peers
5. Peers immediately rebalance, no election timeout delay

## Architecture Decisions

### Why Raft for Queue State?

- **Strong consistency**: Guarantees acknowledged messages exist on majority
- **Automatic failover**: No operator intervention when leaders fail
- **Built into distributed-core**: Reuses battle-tested Raft implementation

### Why Consistent Hashing for Ownership?

- **Minimal disruption**: Only ~1/N queues migrate when nodes join/leave
- **Predictable placement**: All nodes agree on ownership deterministically
- **Scalability**: Adding nodes distributes load linearly

### Why Forward Instead of Redirect?

**Forwarding** (Node A → Node B → Node A → Client):
- Client doesn't need retry logic
- No exposed internal cluster topology
- Simpler client libraries

**Redirect** (Node A → 307 to Node B → Client → Node B):
- One fewer network hop
- Requires smart clients that follow redirects
- Exposes internal node addresses

We chose forwarding for simplicity. Operators can set up a K8s Service with
`sessionAffinity: ClientIP` to reduce cross-node forwarding overhead.

## Operational Recommendations

1. **Mount persistent volumes** for `RAFT_DATA_DIR` so Raft state survives pod restarts.
2. **Use StatefulSets** with stable network identities for seed node discovery.
3. **Set proper resource limits** to prevent noisy-neighbor OOM kills mid-election.
4. **Monitor Raft metrics** exposed at `/metrics`:
   - `raft_leader_changes_total` — high churn indicates instability
   - `raft_log_entries` — growing unbounded suggests snapshot issues
5. **Use odd-numbered clusters** (3, 5, 7) for majority quorum tolerance.

## See Also

- **Implementation**: `src/services/ClusterManager.ts`, `src/services/QueueService.ts`
- **Forwarding logic**: `src/api/forwardingMiddleware.ts`
- **Configuration parsing**: `src/config.ts`
- **DNS resolution**: `src/services/DNSResolver.ts`
- **distributed-core docs**: https://github.com/connorhoehn/distributed-core

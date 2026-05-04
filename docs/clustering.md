# Clustering Architecture

This document explains how message-queue uses distributed-core's Raft primitives for multi-node clustering.

## Overview

The message-queue service can run as a distributed cluster with multiple nodes coordinating via Raft consensus. Key capabilities:

- **Queue sharding**: Queues are distributed across nodes using consistent hashing
- **Replication**: Queue operations are replicated to multiple nodes for fault tolerance  
- **Leader election**: Each queue shard has a Raft-elected leader that processes writes
- **Request forwarding**: Clients can connect to any node; requests automatically route to queue owners
- **Automatic failover**: When a node fails, its queues are reassigned to healthy nodes

## Architecture Components

### 1. Cluster Manager (`src/services/ClusterManager.ts`)

Initializes and manages the distributed-core `Cluster` instance. Responsibilities:

- Resolves seed nodes from Kubernetes StatefulSet DNS (with exponential backoff for DNS delays)
- Creates cluster with TCP/WebSocket transport, Raft entity registry, and HashPlacement
- Configures Raft timers (election: 1-3s, heartbeat: 100ms)
- Provides singleton access to the cluster instance

**Configuration** (via environment variables):
```
NODE_ID=message-queue-0
SEED_NODES=message-queue-0.message-queue-headless:9090,message-queue-1.message-queue-headless:9090
CLUSTER_BASE_PORT=9090
CLUSTER_TRANSPORT=tcp
RAFT_DATA_DIR=/data/raft
RAFT_SNAPSHOT_THRESHOLD=1000
REPLICATION_FACTOR=3
CLUSTER_ENABLED=true
```

### 2. Queue Ownership Model

Queues are assigned to nodes using **consistent hashing** (HashPlacement with 100 virtual nodes per physical node):

```typescript
// ClusterManager creates cluster with HashPlacement
placement: new HashPlacement(100)
```

When a queue is created:
1. QueueService calls `cluster.router.claim(queueName)` to register ownership
2. The consistent hash ring determines which node owns this queue
3. The EntityRegistry replicates this ownership information via Raft

**Benefits**:
- Minimal queue migration when nodes join/leave (only affected ranges move)
- Even distribution across nodes
- Predictable routing (same queue name always hashes to same node)

### 3. Request Forwarding (`src/services/QueueService.ts`)

When an HTTP request arrives at a non-owner node, it's transparently forwarded to the owning node:

```typescript
private async executeOrForward<T>(
  queueName: string,
  operation: string,
  localHandler: () => Promise<T>
): Promise<T> {
  if (!this.cluster) {
    return localHandler(); // Single-node mode
  }

  const route = this.cluster.router.route(queueName);
  
  if (!route || route.nodeId === this.cluster.clusterManager.getNodeId()) {
    // We own this queue - execute locally
    return localHandler();
  }

  // Forward to owning node
  return this.cluster.peer.requestPeer<any, T>(
    route.nodeId,
    `queue:${operation}`,
    { queue_name: queueName, /* ... */ },
    { timeoutMs: 5000 }
  );
}
```

**Peer request handlers** are registered for all queue operations:
- `queue:send`, `queue:sendBatch`
- `queue:receive`
- `queue:delete`, `queue:deleteQueue`
- `queue:changeVisibility`
- `queue:getAttributes`, `queue:purge`

This enables location-transparent operations - clients don't need to know which node owns which queue.

### 4. Raft Consensus for Queue Operations

Each queue is backed by a Raft-replicated entity. Write operations follow this path:

1. **Propose**: Client sends write (e.g., `sendMessage`) to any node
2. **Forward**: Non-owner nodes forward to the owner via PeerMessaging
3. **Raft propose**: Owner node proposes the operation to its Raft group
4. **Replicate**: Operation log entry is replicated to majority of nodes
5. **Commit**: Once majority acknowledges, the operation commits
6. **Apply**: Committed operation is applied to the local `InMemoryBatchedQueue`
7. **Respond**: Success returned to client

**Key distributed-core APIs used**:
- `EntityRegistry.proposeEntity()`: Register queue ownership
- `Cluster.router.claim()`: Claim queue ownership in the hash ring
- `Cluster.router.route()`: Determine owner of a queue
- `PeerMessaging.requestPeer()`: Forward requests to remote nodes
- `RaftEntityRegistry`: Raft-backed entity ownership (configured in ClusterManager)

### 5. Leader Election

Raft handles leader election automatically. For each queue shard:

- The EntityRegistry elects a leader via Raft consensus
- Only the leader processes write operations
- Followers forward writes to the leader (via request forwarding)
- On leader failure, Raft re-elects a new leader within election timeout (1-3s)

**Role changes** are handled internally by distributed-core's Raft implementation. The RaftNode emits:
- `'role-change'`: Follower ↔ Candidate ↔ Leader transitions
- `'leader-change'`: New leader elected

### 6. Read Path

Read operations (e.g., `receiveMessage`) can be served by any replica:

- **Bounded-staleness reads**: Followers can serve reads with `maxStalenessMs` bound
- **Lease-based reads**: Leader uses read leases to serve linearizable reads without quorum
- **Request forwarding**: Non-owner nodes forward to owner (which may be leader or follower)

Currently, all reads are forwarded to the queue owner for simplicity. Future optimization: followers could serve reads with bounded staleness.

### 7. Consumer Group Coordination

Consumer groups are also Raft-replicated using `ConsumerGroupStateMachine`:

- **Join/Leave**: Consumer registration is replicated across nodes
- **Heartbeat**: Heartbeats are forwarded to the group coordinator node
- **Rebalance**: Partition assignments are coordinated via Raft consensus
- **Offset commits**: Consumer offsets are replicated for durability

**distributed-core APIs**:
- `ConsumerGroupStateMachine`: Raft state machine for consumer groups
- Commands: `cg-join`, `cg-leave`, `cg-heartbeat`, `cg-rebalance`
- Facades: `RaftConsumerGroup`, `InMemoryConsumerGroup`

### 8. Failure Handling

**Node failure** (detected via gossip/heartbeat timeout):
1. ClusterManager emits `'member-left'` event
2. ResourceRouter emits `'resource:orphaned'` for queues owned by dead node
3. Consistent hash ring recomputes ownership (removes dead node)
4. Surviving nodes claim orphaned queues via `router.claim()`
5. Raft re-elects leaders for affected shards

**Network partition**:
- Minority partitions cannot commit writes (need quorum)
- Reads may serve stale data (bounded by `maxStalenessMs`)
- When partition heals, Raft reconciles state

**Split brain prevention**: Raft's quorum requirement (majority of nodes) prevents split brain.

## Deployment

### Kubernetes StatefulSet

Helm chart deploys message-queue as a StatefulSet with:
- Stable network identities (`message-queue-0`, `message-queue-1`, `message-queue-2`)
- Headless service for pod-to-pod DNS
- Persistent volumes for Raft data (`/data/raft`)

**Seed node discovery**:
```yaml
env:
  - name: SEED_NODES
    value: "message-queue-0.message-queue-headless:9090,message-queue-1.message-queue-headless:9090"
```

ClusterManager uses DNS resolver with exponential backoff to handle DNS propagation delays during StatefulSet startup.

### Scaling

**Scale up** (add nodes):
1. Kubernetes creates new pod(s)
2. New pod resolves seed nodes and joins cluster
3. Consistent hash ring rebalances - some queues move to new node
4. Old owners transfer state to new owners

**Scale down** (remove nodes):
1. Kubernetes sends SIGTERM to pod(s)
2. ClusterManager calls `cluster.stop()` for graceful leave
3. Remaining nodes detect departure
4. Queues are reassigned to surviving nodes

**Recommended**: Scale in increments of 1-2 nodes to minimize churn.

## Monitoring & Debugging

### Metrics

Prometheus metrics for cluster health:
- `mq_cluster_nodes_total`: Number of nodes in cluster
- `mq_cluster_leader_elections_total`: Leader election count
- `mq_raft_proposals_total`: Raft proposals submitted
- `mq_raft_commits_total`: Raft commits applied
- `mq_request_forwards_total`: Requests forwarded to other nodes
- `mq_failovers_total`: Node failover events

### Logs

Key log events:
- `"Creating cluster instance"`: Cluster startup
- `"Claimed queue ownership"`: Queue assigned to this node
- `"Forwarding request to owner"`: Request routed to remote node
- `"Failed to forward request"`: Forwarding error (check network/node health)

### CLI Introspection

```bash
# Check cluster status
npx tsx src/cli/index.ts cluster status

# List queue ownership
npx tsx src/cli/index.ts cluster queues

# Show node membership
npx tsx src/cli/index.ts cluster members
```

### Common Issues

**Queue not found after node restart**:
- Check if queue was registered in EntityRegistry
- Verify Raft data directory is persistent (mounted PVC)
- Check logs for "Failed to claim queue ownership"

**High request forwarding latency**:
- Check network latency between nodes
- Consider enabling connection pooling (task #672)
- Verify nodes are in same region/zone

**Cluster won't form**:
- Check SEED_NODES configuration
- Verify pod DNS is working (`nslookup message-queue-0.message-queue-headless`)
- Check ClusterManager logs for DNS resolution errors

**Raft leader election storms**:
- Check network stability between nodes
- Verify Raft timers are appropriate for your network latency
- Look for `'role-change'` log spam

## References

- **distributed-core docs**: [Cluster API](https://github.com/connorhoehn/distributed-core/blob/main/docs/cluster.md)
- **Raft paper**: [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf)
- **Consistent hashing**: [Dynamo paper](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)

## Future Enhancements

- **Cross-DC replication**: Replicate queues across data centers for geo-redundancy
- **Read replicas**: Serve reads from followers with bounded staleness
- **Partition migration**: Live migration of queues between nodes without downtime
- **Admission control**: Rate limit queue operations during cluster rebalance

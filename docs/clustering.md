# Clustering with distributed-core Raft Integration

**Status**: Implementation Guide  
**Last Updated**: 2026-05-04

## Overview

This document explains how to wire distributed-core's Raft primitives for distributed queue operations across multiple nodes. The message-queue service uses `distributed-core` as a dependency for multi-node coordination via Raft consensus.

## Architecture

```
┌────────────────┐      ┌────────────────┐      ┌────────────────┐
│   Node A       │      │   Node B       │      │   Node C       │
│                │      │                │      │                │
│ ┌────────────┐ │      │ ┌────────────┐ │      │ ┌────────────┐ │
│ │QueueService│ │      │ │QueueService│ │      │ │QueueService│ │
│ └─────┬──────┘ │      │ └─────┬──────┘ │      │ └─────┬──────┘ │
│       │        │      │       │        │      │       │        │
│ ┌─────▼──────┐ │      │ ┌─────▼──────┐ │      │ ┌─────▼──────┐ │
│ │ Batched    │ │      │ │ Batched    │ │      │ │ Batched    │ │
│ │ Queue      │ │      │ │ Queue      │ │      │ │ Queue      │ │
│ └─────┬──────┘ │      │ └─────┬──────┘ │      │ └─────┬──────┘ │
│       │        │      │       │        │      │       │        │
│ ┌─────▼──────────────────────┼────────────────────────▼──────┐ │
│ │          Raft Consensus Layer (distributed-core)            │ │
│ └────────────────────────────┬────────────────────────────────┘ │
└──────────────────────────────┼──────────────────────────────────┘
                               │
                     Replicated State Log
```

## distributed-core Primitives Used

### 1. InMemoryBatchedQueue

**Purpose**: Queue storage with lease-based message visibility.

**Key Methods**:
- `enqueueBatch(envelopes)` - Add messages to queue
- `leaseBatch(workerId, { maxItems, leaseTimeoutMs })` - Lease messages for processing
- `completeBatch(leaseIds)` - Mark messages as successfully processed
- `nackBatch(leaseIds)` - Return messages to queue (processing failed)

**Raft Integration**: Under the hood, `InMemoryBatchedQueue` uses Raft to replicate enqueue/lease/complete operations across nodes. Each operation is a Raft log entry that is committed to a quorum before being applied locally.

**Usage in QueueInstance**:
```typescript
const batchedQueue = new InMemoryBatchedQueue<InternalMessage>();
const queueInstance = new QueueInstance(queueConfig, batchedQueue);

// Send message - replicated via Raft
await queueInstance.sendMessage({ queue_name: 'my-queue', message_body: 'hello' });

// Receive message - lease coordinated via Raft
const response = await queueInstance.receiveMessage({ 
  queue_name: 'my-queue', 
  max_number_of_messages: 10 
});
```

### 2. Cluster

**Purpose**: Manage Raft cluster membership, leader election, and node health.

**Key Methods**:
- `start()` - Join cluster and begin Raft consensus
- `stop()` - Gracefully leave cluster
- `isLeader()` - Check if current node is Raft leader
- `getMembers()` - Get list of cluster members

**Usage in ClusterManager**:
```typescript
import { Cluster } from 'distributed-core';

const cluster = new Cluster({
  nodeId: process.env.NODE_ID || 'node-0',
  bindAddress: '0.0.0.0:9000',
  seedNodes: process.env.SEED_NODES?.split(',') || [],
});

await cluster.start();
```

### 3. RaftEntityRegistry (Future)

**Purpose**: Register distributed entities (queues, consumer groups) that require Raft-coordinated state.

**Planned Usage**:
```typescript
// Register queue as Raft entity
const registry = new RaftEntityRegistry(cluster);
await registry.register('queue', queueName, {
  owner: currentNodeId,
  partitionKey: queueName,
});

// On leader election, ownership may migrate
registry.onOwnershipChange((entityType, entityId, newOwner) => {
  if (entityType === 'queue' && newOwner === cluster.nodeId) {
    // This node is now responsible for this queue
    queueService.activateQueue(entityId);
  }
});
```

## Queue Ownership Model

### Single-Node (Current)

Each queue instance is independent. No cross-node coordination.

### Multi-Node (Phase 2)

Queues are partitioned across nodes:

1. **Partition Key**: `queue_name` hashed to determine owning node
2. **Ownership Assignment**: Raft leader assigns partitions on cluster membership changes
3. **Replication**: All nodes replicate queue state via Raft, but only owner node accepts writes
4. **Failover**: On owner failure, Raft leader reassigns partition to surviving node

**Benefits**:
- **Consistent hashing**: Even load distribution
- **Automatic rebalancing**: On node join/leave
- **Fault tolerance**: Partition migrates on node failure

## Message Flow Across Nodes

### Send Message

```
Client → Node A → BatchedQueue.enqueueBatch() 
                     ↓
                 Raft Propose
                     ↓
            Replicate to Quorum (Node B, Node C)
                     ↓
                 Raft Commit
                     ↓
        Apply to local queue on all nodes
                     ↓
              Return success to Client
```

**Latency**: 1 network round-trip for Raft quorum (typically 10-50ms)

### Receive Message

```
Client → Node B → BatchedQueue.leaseBatch()
                     ↓
                 Raft Propose (lease claim)
                     ↓
            Replicate to Quorum
                     ↓
                 Raft Commit
                     ↓
        Mark message as leased on all nodes
                     ↓
          Return message to Client
```

**Visibility Timeout**: Coordinated via Raft lease. If Node B crashes, lease expires globally and message becomes visible again.

## FIFO Ordering Guarantees

FIFO queues require strict ordering within a message group. Raft provides linearizability:

1. **Sequential Writes**: All messages in a group go through Raft leader
2. **Commit Order**: Raft log defines global order
3. **Apply Order**: All nodes apply log entries in same order

**Example**:
```
Group "user-123" messages: [msg1, msg2, msg3]
Raft log: [entry-1: msg1, entry-2: msg2, entry-3: msg3]
Node A applies: msg1 → msg2 → msg3
Node B applies: msg1 → msg2 → msg3  (same order)
Node C applies: msg1 → msg2 → msg3  (same order)
```

## Consistency Model

### Standard Queues
- **Consistency**: Linearizable (via Raft)
- **Delivery**: At-least-once (due to lease timeouts)
- **Ordering**: Best-effort (not guaranteed across groups)

### FIFO Queues
- **Consistency**: Linearizable (via Raft)
- **Delivery**: Exactly-once within dedup window
- **Ordering**: Strict FIFO within message group

## Cluster Configuration

### Environment Variables

```bash
# Node identity
NODE_ID=node-0

# Raft bind address
RAFT_BIND_ADDRESS=0.0.0.0:9000

# Seed nodes for cluster discovery
SEED_NODES=node-0.mq.svc.cluster.local:9000,node-1.mq.svc.cluster.local:9000,node-2.mq.svc.cluster.local:9000

# Cluster size (for quorum calculation)
CLUSTER_SIZE=3
```

### Kubernetes Example

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: message-queue
spec:
  serviceName: mq
  replicas: 3
  selector:
    matchLabels:
      app: message-queue
  template:
    metadata:
      labels:
        app: message-queue
    spec:
      containers:
      - name: mq
        image: message-queue:latest
        env:
        - name: NODE_ID
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: RAFT_BIND_ADDRESS
          value: "0.0.0.0:9000"
        - name: SEED_NODES
          value: "message-queue-0.mq:9000,message-queue-1.mq:9000,message-queue-2.mq:9000"
        ports:
        - containerPort: 3000  # HTTP API
        - containerPort: 9000  # Raft
```

## Failure Scenarios

### Node Crash

1. Raft detects missing heartbeats
2. Leader election if crashed node was leader
3. Leases held by crashed node expire
4. Messages become visible again on surviving nodes

**Recovery Time**: Typically 5-10 seconds for leader election

### Network Partition

1. Minority partition cannot reach quorum
2. Minority partition rejects writes (returns 503)
3. Majority partition continues operating
4. On partition heal, minority catches up via Raft log replay

**Availability**: Majority-side remains available

### Split Brain Prevention

Raft's quorum requirement prevents split brain:
- Write requires N/2 + 1 nodes
- Partition with <quorum cannot commit writes
- Only one partition can ever have quorum

## Performance Considerations

### Write Latency

- **Single node**: <1ms (in-memory)
- **3-node cluster**: 10-50ms (Raft quorum)
- **5-node cluster**: 20-80ms (more nodes = more replication)

**Recommendation**: 3-node cluster for most workloads (good latency + fault tolerance)

### Throughput

- **Raft bottleneck**: Leader must serialize all writes
- **Expected**: 5,000-10,000 msg/sec per cluster (depends on message size, network)
- **Horizontal scaling**: Run multiple independent clusters, route by queue name

### Memory Usage

- **Replication factor**: 3x (each message stored on 3 nodes)
- **Raft log**: Grows unbounded without snapshotting
- **Compaction**: Periodic snapshot + truncate log (future work)

## Testing Cluster Behavior

### Local Multi-Node Setup

```bash
# Terminal 1: Start node-0
NODE_ID=node-0 RAFT_BIND_ADDRESS=127.0.0.1:9000 \
  SEED_NODES=127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 \
  npm start

# Terminal 2: Start node-1
NODE_ID=node-1 RAFT_BIND_ADDRESS=127.0.0.1:9001 \
  SEED_NODES=127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 \
  PORT=3001 npm start

# Terminal 3: Start node-2
NODE_ID=node-2 RAFT_BIND_ADDRESS=127.0.0.1:9002 \
  SEED_NODES=127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 \
  PORT=3002 npm start
```

### Chaos Testing

```bash
# Send messages to node-0
curl -X POST http://localhost:3000/api/v1/queues/test-queue/messages \
  -d '{"message_body": "msg1"}'

# Kill node-0
kill <pid>

# Receive from node-1 (should get msg1)
curl http://localhost:3001/api/v1/queues/test-queue/messages
```

## Monitoring

### Key Metrics

- `raft_leader_elections_total` - Leader election count (should be low)
- `raft_commit_latency_ms` - Time to commit Raft entry (p50/p95/p99)
- `raft_log_size` - Number of uncommitted entries (monitor for log growth)
- `cluster_members` - Current cluster size

### Health Checks

```bash
# Check if node is part of cluster
curl http://localhost:3000/health

# Check Raft leader status
curl http://localhost:3000/api/v1/cluster/status
```

## Migration Path

### Phase 1 (Current): Single-Node
- No Raft coordination
- Each node operates independently

### Phase 2: Multi-Node with Raft
- Enable Raft via `SEED_NODES`
- All queue operations go through Raft
- Cross-node message visibility

### Phase 3: Sharded Clusters
- Multiple independent Raft clusters
- Router layer assigns queues to clusters
- Scale beyond single-cluster throughput limit

## References

- [distributed-core Repository](https://github.com/connorhoehn/distributed-core)
- [Raft Consensus Algorithm](https://raft.github.io/)
- [Multi-Node Architecture Spec](docs/spec/multi-node-architecture.md)

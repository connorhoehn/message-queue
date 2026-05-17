# Event-Catalog Binding

**Status:** Stable
**Audience:** event-catalog operators wiring `DurableTransport` to
message-queue; any other consumer that probes message-queue's health
and posts events through `/api/v1/queues/{name}`.
**Owner:** message-queue (Phase 4: Event-Catalog Binding).

## Purpose

This document is the consumer-facing contract for talking to a
running message-queue instance. The probe and URL conventions below
are covered by `test/integration/health-ready-contract.test.ts`, so
if you pin to them you can rely on them surviving routine
message-queue releases.

## `MESSAGE_QUEUE_URL` convention

`MESSAGE_QUEUE_URL` is the **bare origin** of the message-queue
service — no path, no trailing slash.

- Single-node dev: `http://localhost:3000`
- Compose: `http://message-queue:3000`
- Kubernetes service: `http://message-queue.default.svc.cluster.local:3000`

The `/api/v1` prefix is **not** part of `MESSAGE_QUEUE_URL`. It lives
in the consumer's route paths instead. Consumer code composes URLs
like this:

```ts
const queueOps = `${MESSAGE_QUEUE_URL}/api/v1/queues/${queueName}`;
const health   = `${MESSAGE_QUEUE_URL}/health`;
const ready    = `${MESSAGE_QUEUE_URL}/ready`;
```

This split keeps operators out of versioning churn. When a future
`/api/v2` ships, consumers bump their pinned dep and the
in-consumer path constant changes; deployments don't have to update
`MESSAGE_QUEUE_URL` everywhere.

## Probe contract — `GET /health`

Used by event-catalog (and other consumers) to decide whether
message-queue is reachable and serving traffic.

### Single-node mode (`CLUSTER_ENABLED` unset or `false`)

```json
{ "status": "healthy" }
```

- **Status code:** `200 OK`.
- **Body:** exactly `{"status":"healthy"}`. No `cluster` field is
  present in single-node mode. Consumers MUST NOT require its
  presence.

### Cluster mode (`CLUSTER_ENABLED=true`) — quorum present

```json
{
  "status": "healthy",
  "cluster": {
    "node_id": "node-A",
    "peer_count": 3,
    "leader_id": null,
    "is_leader": false,
    "members": ["node-A", "node-B", "node-C"],
    "has_quorum": true
  }
}
```

- **Status code:** `200 OK`.
- **`leader_id` is always `null`** and **`is_leader` is always
  `false`** in the current architecture: Raft was removed in Wave 3
  and the durable state of record is DynamoDB. The fields are kept
  for forward compatibility with future ownership schemes.
- **`has_quorum`** is `peer_count >= floor(REPLICATION_FACTOR / 2) + 1`.

### Cluster mode — quorum lost

```json
{
  "status": "degraded",
  "cluster": { "...": "...", "has_quorum": false }
}
```

- **Status code:** `200 OK` (the node is still serving; the cluster
  is just under-replicated). Consumers SHOULD treat `degraded` as
  "available but flag operators."

### Cluster mode — cluster facade not initialized

```json
{ "status": "unhealthy" }
```

- **Status code:** `503 Service Unavailable`.

## Probe contract — `GET /ready`

Used by orchestrators / load balancers to decide whether traffic can
be routed to this instance.

### Single-node mode — ready

```json
{ "status": "ready" }
```

- **Status code:** `200 OK`.

### Cluster mode — ready

```json
{
  "status": "ready",
  "cluster": { "node_id": "node-A", "peer_count": 3 }
}
```

- **Status code:** `200 OK`.

### Cluster mode — not ready

| Reason                      | Status | Body                                                  |
|-----------------------------|--------|-------------------------------------------------------|
| Cluster facade not started  | `503`  | `{"status":"not_ready","reason":"cluster not initialized"}` |
| No peers discovered yet     | `503`  | `{"status":"not_ready","reason":"no peers discovered"}`     |

Consumers SHOULD retry against `/ready` (with backoff) on `503` and
treat a sustained `503` as instance-down.

## Queue operations consumed by `DurableTransport`

The probe contract above gates traffic; the actual durable transport
work happens against:

- `POST   ${MESSAGE_QUEUE_URL}/api/v1/queues` — create a queue.
- `PUT    ${MESSAGE_QUEUE_URL}/api/v1/queues/{name}` — idempotent
  create/update (Phase 4.1; safe to re-call with the same body).
- `POST   ${MESSAGE_QUEUE_URL}/api/v1/queues/{name}/messages` — enqueue
  one envelope.
- `GET    ${MESSAGE_QUEUE_URL}/api/v1/queues/{name}/messages` — receive
  up to `maxMessages` (default 10) with lease.
- `DELETE ${MESSAGE_QUEUE_URL}/api/v1/queues/{name}/messages/{receipt}`
  — ack a leased message.

See `README.md` for the full operation list and SQS-style request /
response shapes. Schema validation behavior (when
`SCHEMA_VALIDATION_ENABLED=true`) is documented separately in
`docs/spec/`.

## Stability guarantees

The shapes documented in this file are pinned by
`test/integration/health-ready-contract.test.ts`. Specifically:

- Status codes for `/health` and `/ready` will not change without a
  major-version bump.
- Field names in the success-path bodies (`status`, `cluster.node_id`,
  `cluster.peer_count`, `cluster.leader_id`, `cluster.is_leader`,
  `cluster.members`, `cluster.has_quorum`) will not be renamed or
  removed without a major-version bump.
- New optional fields MAY be added; consumers MUST tolerate unknown
  keys (no strict-shape decoding).

If you find a divergence between this document and the live service,
file an issue against message-queue — the test should have caught it.

# Cluster Test Bugs — open issues from Wave 2 / MQ-4 triage

> Created 2026-05-14. Tracks genuine bugs surfaced (but **not** fixed) during
> Wave 2 / MQ-4. Wave 2 only triaged failing cluster integration suites; the
> bugs below are real and need follow-up work after — or independent of —
> the Wave 3 / MQ-5 Raft removal.
>
> Wave 2 / MQ-4 bucket key (see commit `chore(message-queue): triage failing
> cluster suites for Raft removal (wave2-mq-4)`):
>
> - **B1 delete-pending-Raft-removal** — `describe.skip()`'d with
>   `TODO(wave3-mq-5)` markers; will be deleted when Raft goes away.
> - **B2 convert-to-single-node** — none identified; the cluster suites are
>   fundamentally multi-node tests and don't have single-node analogues
>   worth rewriting (single-node DLQ/visibility/consumer-group coverage
>   already exists in passing suites).
> - **B3 genuine-bugs** — listed below. Left failing intentionally so the
>   bug is visible.

## CDC-1 — `CrossDCReplicationService.initialize` test setup is missing required `targetBaseUrl`

**Suite:** `test/integration/cross-dc-replication.test.ts`
**Test:** `should replicate message from cluster-A to cluster-B`

**Symptom:** `expect(targetResponse.messages).toHaveLength(1)` — got 0.

**Diagnosis:** `ReplicationConfig` (in `src/services/CrossDCReplication.ts`)
requires `targetBaseUrl: string`, but the test calls
`replicationService.initialize({ sourceClusterId, targetClusterId, policy,
replicationQueues })` with no `targetBaseUrl`. The replicator silently
proceeds; when the source-side mutation feed fires (or doesn't), there is no
remote URL to POST to, so the target `QueueService` never receives the
message.

**Fix sketch:**
1. Add a runtime guard in `initialize()` that throws when `targetBaseUrl` is
   missing.
2. In the test, stand up an HTTP server on a random port whose
   `POST /api/v1/replicate` route applies the mutation against the
   `targetQueueService` in-process.
3. Pass that URL as `targetBaseUrl`.

---

## CDC-2 — No `sourceFeeds` wired: replication is configured but no mutations ever flow

**Suite:** `test/integration/cross-dc-replication.test.ts`
**Test:** `should handle bidirectional replication`

**Symptom:** `expect(messagesInA).toContain('from B to A')` — empty.

**Diagnosis:** In `CrossDCReplicationService.initialize` the replicator is
constructed with `sourceFeeds: []`. With no feeds, the
`CrossDCReplicator.apply` callback is never invoked. Even with `CDC-1`
fixed, the replicator has nothing to forward because `QueueService` never
publishes a change-feed entry on `sendMessage`.

**Fix sketch:**
1. Add a `ChangeFeed`-style emitter inside `QueueService.sendMessage` (or
   subscribe to the existing internal event bus, if any) keyed by queue
   name.
2. Wire those feeds into `CrossDCReplicator` via the `sourceFeeds` option.
3. Verify the replicator's `apply` callback fires when a message is sent.

---

## CDC-3 — Replication lag metric is never updated end-to-end

**Suite:** `test/integration/cross-dc-replication.test.ts`
**Test:** `should update replication lag metric`

**Symptom:** `status.lagMs` is `undefined` (test expects a number ≥ 0).

**Diagnosis:** `getReplicationStatus()` reads `lagMs` from an internal field
that is only updated inside the `apply` path, which (per CDC-2) never runs.
Until CDC-2 is fixed the lag metric will always be unset.

**Fix sketch:** depends on CDC-2 — once feeds emit and `apply` runs, ensure
the time delta between mutation emit and remote-ack is captured into the
`lagMs` accessor. Add a unit test that mocks the apply path and verifies
`lagMs` is non-undefined after one mutation.

---

## Notes / non-bugs intentionally **out of scope** for Wave 2 / MQ-4

The following failing tests were inspected and **not** triaged because they
are unrelated to cluster behavior. They are listed here only so a future
sweep doesn't re-discover them from scratch.

- `test/integration/message-replay.test.ts` — 8 failures, all
  `TypeError: queueService.replayMessages is not a function`. The
  `replayMessages` API simply doesn't exist on `QueueService`. Pure feature
  gap, not Raft-related.
- `test/integration/consumer-group-safety.test.ts` — 3 failures around
  generation-number tracking on rebalance (single-node). Pre-existing
  generation-counter bug; out of scope for cluster triage.
- `test/integration/websocket*.test.ts` — `metricsCollector.setWsConnectionsActive
  is not a function`. Metrics shim drift; unrelated.
- `test/integration/http-api.test.ts`, `schema-validation.test.ts`,
  `webhook-notifications.test.ts` — pre-existing failures, not cluster
  suites.

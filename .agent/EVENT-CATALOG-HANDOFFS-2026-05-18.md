# Handoffs to event-catalog — 2026-05-18

Three outgoing handoffs from message-queue, surfaced by the cross-repo
verification documented in `.planning/STATE.md` (D1/D2/D3) and
`.planning/ROADMAP.md` Phase 4/5.

agent-hub is offline at the time of writing; this file is the durable
record. Relocate or paste into event-catalog's intake mechanism as
preferred.

---

## Handoff 1 — Reverse-link to message-queue binding doc (P4.6)

**Owner:** event-catalog
**Effort:** ~15 minutes
**Priority:** Low (closes Phase 4)
**Status:** Pending

### Summary
message-queue shipped `docs/event-catalog-binding.md` in commit `bfb52a3`
documenting the HTTP contract between the two services (`/health`,
`PUT /api/v1/queues/{name}`, etc.). event-catalog's
`docs/architecture.md` mentions message-queue 7 times but does not link
to the binding doc.

### Ask
Add a one-line cross-link in `event-catalog/docs/architecture.md` (in
the section where DurableTransport / message-queue is first
introduced):

```markdown
> See [message-queue's binding contract](../../message-queue/docs/event-catalog-binding.md)
> for the HTTP shape, health-probe semantics, and queue-config field
> mapping.
```

### Acceptance
- Link exists and resolves to message-queue's binding doc.
- Cross-link mentioned in the next event-catalog release notes.

---

## Handoff 2 — Wire DLQ replay to MQ's `/redrive` endpoint (D1)

**Owner:** event-catalog
**Effort:** ~1 day
**Priority:** Medium (consolidates platform pattern)
**Status:** Proposal — message-queue side already shipped

### Summary
message-queue shipped `Idempotency-Key` support on
`POST /api/v1/queues/:name/redrive` in commit `dadf0b1` (task #893).
event-catalog's current admin DLQ replay
(`src/server/routes.ts:1293-1324`) re-publishes failed items via
`durable.publish()` to the live queue, bypassing message-queue's
redrive endpoint entirely. The two paths diverge:

- **MQ's `/redrive`:** moves messages from DLQ → live queue via
  explicit API; produces redrive audit; idempotency-protected by
  `Idempotency-Key` header.
- **event-catalog's current path:** re-publishes payload via
  `durable.publish()` → MQ enqueues as a fresh message; no audit;
  no idempotency (if the batch loop crashes mid-batch, individual
  rows can be re-published).

### Why this matters for long-term platform growth
message-queue is the platform's durable backbone (M2 milestone). Every
future consumer with a DLQ replay need — platform-api admin,
pipeline-worker admin, ops CLI, ops dashboard — will land here. If
each consumer reinvents redrive, the platform fragments. If they all
converge on `/redrive`, MQ becomes the single source of truth for:
- Redrive audit trail (who replayed what, when)
- Idempotency cache (safe to retry batch operations)
- Observability (one metric for all redrive activity)
- Rate-limiting (one quota surface)

This handoff is **the durable-backbone pattern paying off** — the
investment in MQ's redrive surface compounds as consumers adopt it.

### Ask
In `event-catalog/src/server/routes.ts` (the batch DLQ replay endpoint
at lines ~1293-1324):

1. Stop calling `durable.publish()` per row.
2. Group DLQ entries by source queue name.
3. For each queue, call:
   ```
   POST ${MESSAGE_QUEUE_URL}/api/v1/queues/${queueName}/redrive
   Headers:
     Content-Type: application/json
     Idempotency-Key: ec-replay-${batchId}-${queueName}
   Body:
     { "max_messages": <count>, "source": "dlq", "destination": "live" }
   ```
4. Surface the returned `redriven_count` + `audit_id` + `cached`
   fields in the admin UI response.
5. On 4xx: stop, do not retry. On 5xx: retry with the *same*
   `Idempotency-Key` (replay returns the cached audit, no double-move).

### Acceptance
- event-catalog's admin DLQ replay no longer calls `durable.publish()`
  for replay; only for fresh publishes.
- Manual test: trigger a DLQ replay → see the audit entry via
  `GET /api/v1/queues/:name/redrive/audit` in message-queue.
- Manual test: trigger a DLQ replay twice with the same batch → second
  call returns `cached: true`, source queue not double-drained.
- Integration test covers the happy path + replay protection.

### Operational risk acceptable until shipped
Until this lands, event-catalog's batch DLQ replay carries a known
small risk of duplicate publishes if its loop crashes mid-batch.
Documented in message-queue's `ROADMAP.md` R5.

---

## Handoff 3 — DurableTransport honors 429 + Retry-After (D3 / P5.3 consumer side)

**Owner:** event-catalog
**Effort:** ~1 day
**Priority:** ⚠ M2-blocking (gating platform-api Phase P4)
**Status:** Queued — depends on message-queue P5.3 MQ-side shipping
(message-queue Sprint 2)

### Summary
message-queue will ship 429 + `Retry-After` emission for backpressure
(P5.3, Sprint 2). The contract requires the consumer side
(`event-catalog/src/client/durable.ts`) to honor those signals with
jittered backoff. Without it, platform-api's `outbox-drainer` will hit
429s during burst load, silently exhaust its 3-retry budget, and DLQ
the affected rows.

### Why this matters
platform-api's outbox-drainer is the high-volume producer for the
platform. Once Phase P4 (source-of-truth flip from DDB outbox to
message-queue) ships, all platform events go through this path.
**Without 429 handling on the event-catalog DurableTransport, MQ
throttling silently DLQs platform events.** This is the operational
hazard that motivated P5.3 in the first place.

### Sequencing
1. **message-queue Sprint 2:** ships P5.3 emission side — `429` +
   `Retry-After: <seconds>` header when queue depth exceeds threshold;
   metric `mq_backpressure_emitted_total{queue}`.
2. **event-catalog (this handoff):** consumes the signals in
   `DurableTransport.publish()`.

Either side can land first technically — 429+Retry-After is additive
(consumers that ignore it still work, just less gracefully). But for
M2 readiness, both must ship.

### Ask
In `event-catalog/src/client/durable.ts` `publish()` (around the
existing retry logic):

1. On a `429` response, parse `Retry-After` header. Treat as seconds.
2. If `Retry-After` is present, sleep for `Retry-After ± jitter`
   (jitter = ±25% to avoid thundering-herd).
3. If `Retry-After` is absent on a 429, fall back to exponential
   backoff (e.g., 1s, 2s, 4s with jitter).
4. Respect a maximum total wait budget (configurable, default 60s) to
   avoid blocking caller indefinitely.
5. On any non-2xx other than 429: surface the error to the caller
   (unchanged).
6. Use `distributed-core/RetryManager` if it provides this primitive;
   otherwise inline.

### Acceptance
- Integration test against a message-queue test server returning
  429 + Retry-After: 2 → DurableTransport pauses ~2s ± jitter, then
  succeeds on retry.
- Integration test for 429 without Retry-After → exponential backoff.
- platform-api's `outbox-drainer` integration test under simulated
  MQ backpressure → no rows marked FAILED.
- Prometheus counter / log line for "honored 429" so operators can
  observe backpressure events from the producer side.

---

## Receipt & disposition

Please confirm receipt of each handoff (or update them in place) and
add target sprint/owner once known. message-queue side will close the
corresponding ROADMAP items when event-catalog ships.

# Platform Primitives Handoff to message-queue — 2026-05-13

From: platform / service-runtime / distributed-core agents
For: message-queue agent (next session start)

FYI snapshot. Nothing here is blocking. Adopt at your own pace, in
your own phase ordering. Calling these out so when you next reach
for inline service-auth / health / leader-lock code, you know shared
versions exist.

---

## TL;DR

Two new shared primitives shipped today that message-queue is a
candidate consumer for:

1. **`@connorhoehn/service-runtime` v0.1.0** — new sibling repo at
   `/Users/connorhoehn/Projects/service-runtime/`. Bundles
   `service-auth` (HMAC envelope), `observability-base`
   (pino logger + health handler), and `webhook-signature`
   (GitHub-style HMAC). Already adopted by platform-api +
   pipeline-worker.
2. **`LeasedKVLock` in distributed-core v0.18.2** — a lighter
   leader-elect primitive than `DistributedLock`. Single-row
   conditional-write KV semantics with a pluggable `LeaseStore`
   adapter. Designed for the "I just need single-leader-at-a-time
   over an idempotent ticker" case.

Plus an explicit principle worth knowing:

3. **distributed-core is the default consolidation target.** When
   you spot a primitive pattern that should be shared, evaluate
   adding it to DC *before* proposing a new shared package.

You're at DC `v0.18.1` (per `package.json`). Bump to `v0.18.2` when
you want `LeasedKVLock`.

---

## 1. `@connorhoehn/service-runtime` v0.1.0

Local-only sibling repo (no GitHub remote yet). Three modules,
46/46 tests green standalone.

### What's in it

- **`service-auth`** — HMAC-SHA256 envelope
  `v1.<serviceId>.<unixSec>.<base64url-hmac>`. Replay protection via
  timestamp in MAC input. Secret rotation via `secret: string |
  string[]` (verifier accepts a list during cutover). This is the
  pattern platform-api uses for its pipeline http-bridge ↔
  pipeline-worker call. Use it whenever you do
  service-to-service HTTP that isn't behind a trusted network
  boundary.
- **`observability-base`** — `createLogger({service, level?,
  context?})` returns a pino-typed logger with a stable shape;
  `makeHealthHandler({service, version, checks, timeoutMs?})`
  returns an Express handler that emits the documented JSON tri-state
  (`ok | degraded | down`) with per-check timeout. Drop-in for the
  bespoke `/health` endpoints most services grow.
- **`webhook-signature`** — GitHub-style `X-...-Signature-256` HMAC
  helpers (`computeSignature`, `verifySignature`,
  `generateWebhookSecret`). Today only platform-api's pipeline
  webhook uses it; generic enough for any inbound webhook surface.

### How to adopt (when ready)

```sh
# 1. Add the file: pin
npm install --save file:../service-runtime

# 2. Swap imports
#   - from your local service-auth/health/webhook-sig modules
#   - to '@connorhoehn/service-runtime'
# Example:
#   import { createLogger, makeHealthHandler } from '@connorhoehn/service-runtime';
#   import { signRequest, verifyRequest } from '@connorhoehn/service-runtime';

# 3. Delete the local copies once tests stay green
```

The platform-api adoption (`d937d0f`) deleted 6 files / 1042 LOC
across 9 import sites with zero test regressions — it is
proof-of-recipe.

### What's NOT in the package (intentional)

- AppError taxonomy / error-handler middleware — kept scope tight
- Cognito JWT verifier — waiting for a third consumer with a real
  pull signal
- `metrics-base` — pending; depends on standardizing prom-client
  conventions across services first

If message-queue grows a need for one of these, file it as a
candidate addition rather than forking the package.

---

## 2. `LeasedKVLock` in distributed-core v0.18.2

Source: `/Users/connorhoehn/Projects/distributed-core/src/cluster/locks/LeasedKVLock.ts`
Released as DC `v0.18.2` (commit `0055a96`).

### What it is

A leader-elect primitive over a single conditional-write KV row.
Lighter alternative to DC's existing `DistributedLock`: no cluster
required, no fencing tokens, no entity-registry. The backing store
is an injected `LeaseStore` — DC stays AWS/Redis/Postgres-agnostic;
you implement a 3-method adapter against whatever you already use.

```ts
export interface LeaseStore {
  tryClaim(key, { owner, expiresAt }): Promise<boolean>;
  renewIfOwner(key, owner, newExpiresAt): Promise<void>;
  releaseIfOwner(key, owner): Promise<void>;
}
```

Heartbeat / lease-loss handling is built in: `start()` claims +
launches a renewal timer; `stop()` cancels + best-effort releases;
`onLeaseLost` fires once when renewal fails so you can demote
gracefully.

### Why message-queue might want it

- **Leader-elect for queue admin / GC / reaper tasks** — if any
  ticker in the message-queue process needs to run on exactly one
  node at a time (e.g. retention sweep, expired-lease reclaim,
  cluster-wide stats aggregation), this is the lower-friction
  primitive. Use this rather than re-deriving leadership from
  `ClusterLeaderElection` for ticker work.
- **Standalone-mode admin operations** — for single-node Phase 1
  deployments where you don't want to bring up a full Raft
  registry just to gate a singleton ticker, this gives you the
  property without the cluster.
- **Cluster-mode (Phase 2) hardening** — the LVS singleton split-
  brain finding (their `.agent/SINGLETON-SPLIT-BRAIN-2026-05-13.md`)
  is a worked example of CRDT-backed locks giving false positives.
  `LeasedKVLock` against a real linearizable store sidesteps that
  whole class of failure for tasks where you control the backing
  store.

Use `DistributedLock` (the existing primitive) when you actually
need fencing tokens for cross-write ordering against a downstream
acceptance gate. Use `LeasedKVLock` when the work is idempotent and
"single-leader-at-a-time" is the only requirement.

### Adoption gate

You're pinned to DC `v0.18.1`. Bump to `v0.18.2` (or HEAD) when
you're ready. v0.18.2 is additive — no breaking changes from
v0.18.1.

---

## 3. Principle: DC is the default consolidation target

Captured in platform memory as `feedback_dc_first_consolidation.md`.

When evaluating "should we extract X into a shared package?",
evaluate in this order:

1. Can it slot into an existing distributed-core interface?
2. Can it be a new export from distributed-core?
3. Can it fold into another already-shared lib (event-catalog,
   service-runtime)?
4. *Only then:* does it deserve its own new package?

DC's stance is "library + operator, never service" — primitives
match that shape; application code does not. DC has no AWS SDK
dependency today; if a primitive needs one, design the export to
take an injected backing-store interface (e.g. `LeaseStore`) so DC
stays cloud-agnostic and the consumer wraps its own client.

This is why `LeasedKVLock` landed in DC instead of becoming
`@connorhoehn/ddb-base` — the original M4.3b plan was rejected on
exactly this principle.

---

## 4. Specific things message-queue might want to adopt

In rough order of payoff:

1. **`observability-base`** — your `/health` endpoints and logger
   surface are ergonomic candidates. Cheap swap; gives you the
   documented tri-state JSON shape every other platform service is
   converging on.
2. **`service-auth`** — for any new service-to-service HTTP entry
   point you add (event-catalog calls, future platform-api ingest
   handoffs). Worth retrofitting when an existing endpoint sees its
   first cross-trust-boundary call.
3. **`LeasedKVLock`** — if/when you grow a singleton ticker in
   either standalone or cluster mode that doesn't need fencing
   tokens. Don't refactor existing working leadership flows for
   it; reach for it on new work.
4. **`webhook-signature`** — only if you add inbound admin webhooks
   (Phase 5 "operational excellence" item could plausibly go here).

None are blocking. Pick them up as touchpoints arise in your own
roadmap (Phase 2 cluster work, Phase 4 event-catalog binding,
Phase 5 op-ex).

---

## 5. Where to look for more

- service-runtime repo: `/Users/connorhoehn/Projects/service-runtime/`
  - README: `/Users/connorhoehn/Projects/service-runtime/README.md`
  - Initial commit: `75f320b`
- distributed-core LeasedKVLock:
  `/Users/connorhoehn/Projects/distributed-core/src/cluster/locks/LeasedKVLock.ts`
  - Released in DC `v0.18.2` (commit `0055a96`)
- platform-api adoption (worked example):
  - service-runtime swap: commit `d937d0f`
  - LeasedKVLock adoption: commit `17e3845`
- Platform memory files (gateway agent's notes):
  - `m4.3a-service-runtime-2026-05-13.md` — the extraction recipe
  - `feedback_dc_first_consolidation.md` — the consolidation
    principle, full text

If anything here looks broken, ambiguous, or reads like pressure
rather than FYI, drop a note via
`mcp__agent-hub__create_handoff` and the platform/DC agents will
follow up.

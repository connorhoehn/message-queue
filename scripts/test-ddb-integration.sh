#!/usr/bin/env bash
# test-ddb-integration.sh
#
# One-shot DDB-integration smoke harness. Boots the managed-nosql-store
# container from docker-compose.smoke.yml (drop-in DDB-wire backend on
# :8000), runs the six gated integration suites against it, then tears
# the container down. Designed to be runnable from a clean checkout —
# no leftover state across runs.
#
# The six gated suites — skip-by-default in `npm test` so unrelated
# contributor loops stay green:
#   test/integration/ddb-store.test.ts
#   test/integration/ddb-lease-store.test.ts
#   test/integration/ddb-dlq-store.test.ts
#   test/integration/ddb-queue-metadata-store.test.ts
#   test/integration/ddb-consumer-offset-store.test.ts
#   test/integration/managed-nosql-smoke.test.ts
#
# Gating env vars set by this script:
#   MQ_DDB_INTEGRATION=1   — unlocks the five `ddb-*-store` suites
#   MQ_MNS_SMOKE=true      — unlocks managed-nosql-smoke.test.ts
#   MESSAGE_QUEUE_DDB_LIVE=1 — turns probe-miss into a hard failure
#                              (default skips silently; we want a clean
#                              "image up but suite couldn't connect" to
#                              fail the run rather than report all-green)
#   DYNAMODB_ENDPOINT=http://localhost:8000
#   MQ_MNS_ENDPOINT=http://localhost:8000
#   MESSAGE_QUEUE_STORE=ddb
#   MESSAGE_QUEUE_TABLE=mq-smoke
#
# The store is built from its public GitHub repository, at the commit pinned in
# docker-compose.smoke.yml. The first run builds the image, which takes a few
# minutes; later runs reuse it.
#
# MQ_SMOKE_PORT picks another host port when 8000 is taken.
#
# Usage:
#   bash scripts/test-ddb-integration.sh
#
# Exits 0 on success, non-zero on the first failure (compose-up failure,
# health-wait timeout, or jest non-zero). Compose is always torn down
# (and volumes removed) via the EXIT trap, even on Ctrl-C.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

COMPOSE_FILE="docker-compose.smoke.yml"
COMPOSE_PROJECT="${COMPOSE_PROJECT_NAME:-mq-ddb-smoke}"
HEALTH_TIMEOUT="${MQ_SMOKE_HEALTH_TIMEOUT_S:-60}"
export MQ_SMOKE_PORT="${MQ_SMOKE_PORT:-8000}"
ENDPOINT="http://localhost:${MQ_SMOKE_PORT}"

log() { printf '[test-ddb-integration] %s\n' "$*"; }

teardown() {
  local exit_code=$?
  log "tearing down $COMPOSE_FILE (project=$COMPOSE_PROJECT)"
  docker compose -p "$COMPOSE_PROJECT" -f "$COMPOSE_FILE" down -v --remove-orphans >/dev/null 2>&1 || true
  exit "$exit_code"
}
trap teardown EXIT

# Idempotency: any leftover container from a prior run gets cleared
# before we boot, so reruns don't accumulate state.
log "pre-clean: removing any leftover containers/volumes from prior runs"
docker compose -p "$COMPOSE_PROJECT" -f "$COMPOSE_FILE" down -v --remove-orphans >/dev/null 2>&1 || true

log "boot: docker compose -p $COMPOSE_PROJECT -f $COMPOSE_FILE up -d"
docker compose -p "$COMPOSE_PROJECT" -f "$COMPOSE_FILE" up -d

# Wait for the managed-nosql-store container to report healthy. The
# image ships its own ListTables-based healthcheck; we poll
# `docker inspect` rather than re-running the probe so we don't
# double-test the same endpoint.
container_id="$(docker compose -p "$COMPOSE_PROJECT" -f "$COMPOSE_FILE" ps -q managed-nosql-store)"
if [[ -z "$container_id" ]]; then
  log "ERROR: managed-nosql-store container did not start"
  exit 1
fi

log "wait: managed-nosql-store healthy (timeout ${HEALTH_TIMEOUT}s)"
deadline=$(( $(date +%s) + HEALTH_TIMEOUT ))
while :; do
  status="$(docker inspect -f '{{.State.Health.Status}}' "$container_id" 2>/dev/null || echo unknown)"
  if [[ "$status" == "healthy" ]]; then
    log "wait: healthy after $(( $(date +%s) - (deadline - HEALTH_TIMEOUT) ))s"
    break
  fi
  if (( $(date +%s) >= deadline )); then
    log "ERROR: managed-nosql-store not healthy after ${HEALTH_TIMEOUT}s (last status: $status)"
    docker compose -p "$COMPOSE_PROJECT" -f "$COMPOSE_FILE" logs managed-nosql-store | tail -40
    exit 1
  fi
  sleep 1
done

log "run: jest (6 gated suites against managed-nosql-store on :${MQ_SMOKE_PORT})"
AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local \
MQ_DDB_INTEGRATION=1 \
MQ_MNS_SMOKE=true \
MESSAGE_QUEUE_DDB_LIVE=1 \
DYNAMODB_ENDPOINT="$ENDPOINT" \
MQ_MNS_ENDPOINT="$ENDPOINT" \
MESSAGE_QUEUE_STORE=ddb \
MESSAGE_QUEUE_TABLE=mq-smoke \
NODE_OPTIONS='--experimental-vm-modules' \
  npx jest \
    --runInBand \
    --forceExit \
    test/integration/ddb-store.test.ts \
    test/integration/ddb-lease-store.test.ts \
    test/integration/ddb-dlq-store.test.ts \
    test/integration/ddb-queue-metadata-store.test.ts \
    test/integration/ddb-consumer-offset-store.test.ts \
    test/integration/managed-nosql-smoke.test.ts

log "PASS — all six DDB integration suites green against managed-nosql-store"

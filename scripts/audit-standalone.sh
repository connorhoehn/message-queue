#!/usr/bin/env bash
# audit-standalone.sh
#
# Prove that message-queue is installable + testable from a clean
# slate, with no sibling repos on disk, no rsynced .distributed-core,
# no pre-existing node_modules. Mirrors what a downstream consumer
# (or CI fresh-clone) would experience.
#
# Usage: npm run audit:standalone
#
# Exits 0 on success, non-zero on the first failing step.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TMP_DIR="$(mktemp -d -t mq-audit-standalone-XXXXXX)"
trap 'rm -rf "$TMP_DIR"' EXIT

echo "[audit:standalone] repo:    $REPO_ROOT"
echo "[audit:standalone] tmpdir:  $TMP_DIR"

# Copy only the files npm needs — package.json, lockfile, source, configs.
# Crucially, we do NOT copy node_modules or .distributed-core, so this
# proves we can install from a clean slate.
cp -R \
  "$REPO_ROOT/package.json" \
  "$REPO_ROOT/package-lock.json" \
  "$REPO_ROOT/tsconfig.json" \
  "$REPO_ROOT/jest.config.js" \
  "$REPO_ROOT/src" \
  "$REPO_ROOT/test" \
  "$TMP_DIR/"

cd "$TMP_DIR"

echo "[audit:standalone] running: npm ci"
npm ci

echo "[audit:standalone] running: npm test (without MQ_DDB_INTEGRATION — DDB suites should skip)"
NODE_OPTIONS='--experimental-vm-modules --max-old-space-size=4096' \
  npx jest --maxWorkers=2 --workerIdleMemoryLimit=512MB --forceExit

echo "[audit:standalone] PASS — clean install + test cycle succeeded."

# Roadmap: message-queue

## Phase 1: Foundation — Rust + Core Integration (current)
Rust-based message queue library with SQS-compliant semantics. Core primitives, distributed-core integration, unit tests.

## Phase 2: HTTP API + Admin UI
REST/HTTP server wrapping the Rust library. React admin dashboard for queue management, monitoring, DLQ inspection.

## Phase 3: SQS Protocol Compatibility
Wire-compatible SQS API layer so existing SQS clients can point at this service as a drop-in local replacement.

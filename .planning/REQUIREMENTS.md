# Requirements

## Core Requirements (Phase 1)

### SQS-Compliant Semantics

1. **Queue Operations**
   - Create queue with configurable attributes
   - Delete queue
   - List queues
   - Get/set queue attributes

2. **Message Operations**
   - Send message (single and batch)
   - Receive message with configurable visibility timeout
   - Delete message (acknowledgment)
   - Change message visibility timeout

3. **Visibility Timeout**
   - Messages hidden from other consumers while being processed
   - Configurable timeout (0-43200 seconds)
   - Automatic return to queue if not deleted before timeout expires

4. **Dead-Letter Queue (DLQ)**
   - Route messages to DLQ after max receive count exceeded
   - Configurable max receive count
   - DLQ redrive (move messages back to source queue)

5. **FIFO Queues**
   - Exactly-once processing within message group
   - Strict ordering within message group
   - Message deduplication
   - Sequence numbers

### Distributed-Core Integration

- Multi-node coordination for queue state
- Distributed consensus for queue metadata
- Cross-node message visibility

### Testing Requirements

- Unit tests for all core operations
- ≥80% code coverage on critical paths
- Property-based tests for queue invariants
- Integration tests for distributed scenarios

---

## Phase 2 Requirements

### HTTP REST API

- SQS-compatible REST endpoints
- Authentication/authorization
- Request validation
- Error handling

### React Admin UI

- Queue list and creation
- Message browser with filtering
- DLQ management and redrive
- Consumer group monitoring
- Real-time metrics visualization

### CLI Tools

- Queue management commands
- Message send/receive/delete
- DLQ operations
- Consumer group inspection

---

## Phase 3 Requirements

### Advanced Features

- Message replay (time-travel reads)
- Quota management (per-client rate limiting)
- Cross-DC replication
- Multi-tenancy support

### Performance & Reliability

- Benchmarks (messages/second throughput)
- Comprehensive E2E test suite
- Performance regression testing
- Failure injection tests

---

## Non-Functional Requirements

- **Performance:** Support high-throughput message processing
- **Reliability:** No message loss under normal operation
- **Observability:** Structured logging and Prometheus metrics
- **Maintainability:** Clear code structure, comprehensive tests

---
status: draft
title: Distributed Task Scheduler — Quick Revision
tags:
  - scheduling
  - distributed-systems
  - queues
---

# Distributed Task Scheduler — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## 1. Requirements and scope

Schedule one-time and recurring tasks, cancel/reschedule pending runs, route by priority and resource requirements, track status, retry failures and retain execution history. Assume seconds-level scheduling accuracy, durable accepted tasks, at-least-once delivery and horizontally scalable workers. No strict global ordering or general exactly-once side effects. A task is due at its scheduled time; actual start also depends on worker capacity.

## 2. Architecture

```mermaid
flowchart TD
    U[Client] --> LB[Load balancer / Task API]
    LB --> DB[(Sharded PostgreSQL / RDS)]
    DB --> L[Schedule loaders / recurring generator]
    L --> R[(Redis Cluster / sorted sets)]
    R --> D[Dispatcher cluster]
    D -->|Conditional update + outbox| DB
    DB --> O[Outbox publishers]
    O --> Q[RabbitMQ quorum queues]
    Q --> W[CPU / GPU / priority workers]
    W --> E[Execution manager]
    E -->|Claim / heartbeat / completion| DB
    E --> S[(S3 results and logs)]
    DB --> REC[Lease recovery service]
    REC --> DB
    O --> DLQ[Dead letter queue]
    C[etcd partition assignments] -.-> L
    C -.-> D
```

| Component | Choice and responsibility |
|---|---|
| Durable state | PostgreSQL on RDS: transactions, conditional updates, B-tree indexes |
| Near-term scheduling | Redis Cluster: sorted sets scored by due timestamp |
| Delivery | RabbitMQ durable quorum queues, publisher confirms, manual acknowledgments |
| Coordination | etcd leases for loader/dispatcher assignments (optional initially) |
| Large payloads/results | S3; store references in database |
| Monitoring | Prometheus and Grafana |

Start with PostgreSQL polling and RabbitMQ; introduce Redis when frequent due-task discovery becomes expensive. Redis is a rebuildable scheduling index, not the authority for execution ownership.

## 3. Data model

| Table | Key | Important fields |
|---|---|---|
| tasks | task_id UUID | user_id, payload_ref, cron, timezone, next_run_at, priority, resource_type, max_retries, status |
| task_runs | run_id UUID | task_id, scheduled_at, next_attempt_at, status, dispatch_generation, attempt_count, worker_id, lease_expires_at, execution_token, result_ref |
| task_attempts | run_id, attempt_number | worker_id, token, timestamps, status, error |
| task_outbox | event_id UUID | task_id, run_id, generation, routing_key, payload, published_at |

Unique `(task_id, scheduled_at)` prevents duplicate recurring occurrences. Keep all four tables for a task on the same database shard. Index pending runs by `(partition_id, next_attempt_at, run_id)` with a partial index for READY and RETRY_WAIT. Index expired leases separately.

Task = definition; run = scheduled occurrence; attempt = retry of that occurrence. A daily backup has one task, many runs and possibly several attempts per run.

```mermaid
stateDiagram-v2
    [*] --> READY
    READY --> QUEUED
    QUEUED --> RUNNING
    RUNNING --> SUCCEEDED
    RUNNING --> RETRY_WAIT
    RETRY_WAIT --> QUEUED
    RUNNING --> FAILED
    READY --> CANCELLED
    RETRY_WAIT --> CANCELLED
    QUEUED --> CANCELLED
```

QUEUED means durable dispatch intent exists, not necessarily that RabbitMQ already received the message.

## 4. Submission and scheduling

`POST /tasks` accepts a schedule, task type, payload reference, priority and retry policy. Use a client idempotency key to deduplicate submission retries. Persist task/run and creation event atomically. `GET /tasks/{taskId}/runs/{runId}` returns status; cancellation and rescheduling use conditional state changes.

Loader scans upcoming and overdue pending runs using the partial index. A 15-minute look-ahead is not a 15-minute polling interval: a task submitted just after a scan could be late. Use event-driven insertion plus reconciliation every ~30 seconds (illustrative). Paginate scans using `(next_attempt_at, run_id)` to avoid repeatedly reading only the first batch.

Redis key: `scheduler:{17}:pending`; member: `runId:scheduleVersion`; score: epoch milliseconds. The version prevents stale cleanup from deleting a newer retry/reschedule. Repeated ZADD for the same member/version is harmless; stale entries are rejected by PostgreSQL.

## 5. Partitioning and dispatcher routing

`p = hash(taskId) % 128` selects a stable logical partition. A routing map maps partitions to independent RDS primaries. Redis independently hashes the sorted-set key into one of its 16,384 slots. These are different partitioning layers.

Four dispatchers can own 32 logical partitions each. Each polls its assigned keys concurrently with bounded concurrency every five seconds. The cluster-aware Redis client routes commands to physical Redis nodes and handles MOVED/ASK redirections. No global merge is needed: all due tasks should be dispatched.

```mermaid
sequenceDiagram
    participant D as Dispatcher
    participant R as Redis
    participant P as Owning PostgreSQL primary
    participant O as Outbox publisher
    participant Q as RabbitMQ
    D->>R: Read due members (bounded batch)
    R-->>D: Run IDs and versions
    D->>P: Conditional READY/RETRY_WAIT to QUEUED + outbox
    P-->>D: Commit and accepted IDs
    D->>R: Remove exact processed members
    O->>P: Read committed outbox
    O->>Q: Publish persistent message
    Q-->>O: Publisher confirm
    O->>P: Mark published
```

Only nonempty Redis batches need database calls. Group by owning database primary. The database checks due time, state and schedule version, increments dispatch generation and inserts outbox records in the same transaction. Competing dispatchers cannot both win the same transition.

**Lua cannot call RDS or RabbitMQ.** It can atomically manipulate Redis keys in the same hash slot (use hash tags). It is optional here because PostgreSQL is the correctness boundary. Never assume Redis removal and queue publishing are atomic.

## 6. Worker execution and retries

RabbitMQ direct exchange `task.execution` routes to `cpu.high`, `cpu.normal`, `gpu.normal`. Workers subscribe using AMQP and bounded prefetch. Messages carry task ID, run ID, dispatch generation and payload reference.

Worker claims through execution manager: atomic `QUEUED -> RUNNING` conditional on generation, increments execution token and attempt count, records worker and lease. Example lease 60 seconds, heartbeat every 20 seconds. Completion updates run and attempt in one transaction only if owner, token, generation and unexpired lease match. Acknowledge broker message after durable completion or retry decision.

Expired leases are recovered by a background service using conditional updates. Old workers may still be running: fencing rejects stale status updates; external side effects need their own idempotency key (run ID + operation) or fencing support. Exactly-once physical execution is not guaranteed.

Retry with exponential backoff and jitter; set RETRY_WAIT and next_attempt_at, emit outbox event to wake loader. Three retries means four attempts. Terminal failures become FAILED and emit a DLQ event. Duplicate old messages cannot claim a newer dispatch generation.

## 7. Scale the write-heavy database

At 1,000 runs/s, 120-second mean duration and 20-second heartbeat interval, about 120,000 concurrent runs and 6,000 heartbeat row updates/s arise before retries. Lifecycle transitions add thousands more writes. Redis reduces discovery reads, not these writes.

- Batch claims, outbox publishing and heartbeat renewals; keep safety-sensitive decisions synchronous.
- Store progress in Redis, logs/results in S3. Archive completed runs; tune vacuum, indexes, WAL and IOPS.
- Read replicas serve history and optionally bounded-lag scheduling hints; authoritative writes use primary.
- Table partitioning improves maintenance, not multi-server write capacity.
- Shard by task ID across independent RDS primaries; keep related records colocated. Use user-to-task lookup read model for user listing. Rebalance logical partitions with fenced ownership and a controlled cutover.

## 8. Failures and interview cheat sheet

| Failure / question | Answer |
|---|---|
| Loader repeats a task | ZADD same version is idempotent; DB rejects stale hints |
| Redis data loss | Rebuild from pending rows; reconciliation bounds delay |
| Dispatcher dies after commit | Durable outbox still publishes |
| Publisher dies after confirm | Duplicate delivery; generation-aware worker claim |
| Worker dies or loses lease | Recovery schedules retry; stale token rejected |
| DB unavailable | Do not claim or dispatch without authoritative commit |
| RabbitMQ unavailable | Retain outbox, retry with backoff |
| Priority starvation | Separate capacity or weighted consumption |
| Recurring job overlap | Explicit allow/skip/serialize policy; unique occurrence key |
| Queue backlog | Scale workers by queue age and resource capacity |

Monitor scheduling lateness, oldest outbox age, queue age, execution duration, retry rate, expired leases, DB write latency/WAL and Redis memory. Explain the simple architecture first, then introduce Redis, outbox and sharding as bottlenecks emerge.

**Mental model:** Redis discovers due work; PostgreSQL authorizes state transitions; RabbitMQ delivers work; workers execute it. Reliability comes from durable state, retries and idempotency, not a cross-system transaction.

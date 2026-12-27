---
status: draft
title: Distributed Task Scheduler — Interview Deep Dive
tags:
  - scheduling
  - distributed-systems
  - queues
---

# Distributed Task Scheduler — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

## 1. Scope and requirements

Design a service that accepts a task now and executes it at a future time or according to a recurring schedule. Examples: database backups, report generation, notifications and GPU processing. The scheduler coordinates execution; workers implement approved task types. It is not a general DAG workflow engine or hard real-time scheduler.

Functional requirements: submit, inspect, cancel and reschedule tasks; support one-time and cron schedules with timezones; route by priority/resource; retry transient failures; track runs and attempts; retain results and failure history. Define whether recurring runs may overlap, and what happens to missed occurrences.

Non-functional requirements: durable accepted submissions, at-least-once delivery under configured durability assumptions, seconds-level dispatch accuracy under normal load, horizontal scaling, tenant isolation and bounded retries. Do not promise exactly-once arbitrary side effects or a hard execution deadline. Distinguish due-to-dispatch latency from due-to-start latency (queue backlog matters).

## 2. Capacity estimation

Assume 1,000 new runs/s, 120-second average execution, 20-second heartbeat interval, 15-minute look-ahead and five-second Redis polling. These are interview assumptions, not benchmarks.

| Quantity | Calculation | Estimate |
|---|---|---:|
| Runs/day | 1,000 × 86,400 | 86.4 million |
| Concurrent attempts | 1,000 × 120 | 120,000 |
| Near-term entries at steady rate | 1,000 × 900 | 900,000 |
| Heartbeat updates/s | 120,000 / 20 | 6,000 |
| Run history/day at 1 KB/run | 86.4M × 1 KB | 86.4 GB |
| Empty Redis poll commands/s | 128 / 5 | 25.6 |

The near-term estimate assumes all runs are known in advance and excludes overdue/retry backlog. Actual Redis memory includes member strings, skip-list/hash overhead, allocator overhead and replicas; benchmark rather than equating payload size with memory.

A one-time run can cause task insert, run insert, dispatch update, dispatch outbox insert, outbox publication update, worker claim, attempt insert, six heartbeat updates, run completion and attempt completion: about 15 logical row writes, excluding submission outbox and cleanup. At 1,000 runs/s this is roughly 15,000 row writes/s. Recurring runs amortize task definition creation; retries add attempts and dispatch events. Transactions and physical WAL/index writes are different measures.

If a benchmarked primary sustains 10,000 equivalent row writes/s and target utilization is 60%, three primaries cover 15,000 writes/s in a uniform workload (ceil(15,000/6,000)). Allow additional failure and skew headroom. Worker capacity is independent: if a worker supports 20 concurrent tasks, 120,000 concurrent attempts require about 6,000 such workers before headroom.

## 3. Architecture and technology choices

```mermaid
flowchart TD
    U[Clients] --> API[Load balancer / Task API cluster]
    API --> DB[(PostgreSQL / RDS shards)]
    DB --> G[Recurring run generator]
    G --> DB
    DB --> L[Look-ahead loaders]
    L --> R[(Redis Cluster / sorted sets)]
    R --> D[Task dispatchers]
    D -->|Atomic state transition and outbox| DB
    DB --> O[Outbox publishers]
    O --> X[RabbitMQ direct exchange]
    X --> Q1[CPU high priority queue]
    X --> Q2[CPU standard queue]
    X --> Q3[GPU queue]
    Q1 --> W1[Priority workers]
    Q2 --> W2[General workers]
    Q3 --> W3[GPU workers]
    W1 --> E[Execution manager]
    W2 --> E
    W3 --> E
    E --> DB
    E --> S[(S3 results and logs)]
    DB --> REC[Lease recovery and reconciliation]
    REC --> DB
    O --> DLQ[Terminal failure queue]
    C[etcd assignment coordinator] -.-> L
    C -.-> D
```

PostgreSQL is authoritative for task state because local transactions and conditional updates fit the lifecycle. RDS supplies managed database infrastructure, not automatic application sharding. Redis Cluster provides efficient time-ordered discovery. RabbitMQ quorum queues provide durable work delivery, routing and acknowledgments; Kafka is an alternative for replayable event streams but delayed task retries and per-message work acknowledgment are more natural in RabbitMQ. S3 stores large immutable payloads/results. etcd coordinates logical partition assignments, not task execution ownership. Prometheus/Grafana monitor the system.

Start with indexed PostgreSQL polling and RabbitMQ. Add Redis only when discovery reads or scheduling latency justify another component. The reference architecture below is the scaled version.

## 4. APIs and data models

```http
POST /tasks
Idempotency-Key: client-request-123
Content-Type: application/json
```

```json
{
  "type": "GENERATE_REPORT",
  "schedule": {"type": "ONCE", "at": "2027-01-01T10:00:00Z"},
  "payloadRef": "s3://task-inputs/report-123",
  "priority": "HIGH",
  "resourceType": "CPU",
  "maxRetries": 3,
  "timeoutSeconds": 300
}
```

Return 201 with task ID and initial run ID after durable commit. A recurring schedule accepts cron and timezone instead. Other APIs: `GET /tasks/{taskId}`, `GET /tasks/{taskId}/runs?cursor=...`, `GET /tasks/{taskId}/runs/{runId}`, `POST /tasks/{taskId}/cancel`, `PATCH /tasks/{taskId}` with expected version. Authenticate and authorize by tenant; validate payload references, task types, schedule and quotas. A submission idempotency key must be scoped to tenant and request body; reuse with different payload is a conflict. With task-ID sharding, route submission retries consistently using a durable request-key directory or a deterministic task UUID derived from tenant/request key.

### 4.1 Task, run and attempt

A daily backup T101 generates R101 on Monday, R102 on Tuesday and R103 on Wednesday. Tuesday might fail twice and succeed on attempt three. A retry is not a new scheduled occurrence. IDs in examples are shorthand for UUIDs.

```sql
CREATE TABLE tasks (
  task_id UUID PRIMARY KEY,
  partition_id INT NOT NULL,
  user_id UUID NOT NULL,
  task_type TEXT NOT NULL,
  payload_ref TEXT,
  schedule_type TEXT NOT NULL,
  cron_expression TEXT,
  timezone TEXT,
  next_run_at TIMESTAMPTZ,
  priority INT NOT NULL,
  resource_type TEXT NOT NULL,
  max_retries INT NOT NULL CHECK (max_retries >= 0),
  timeout_seconds INT NOT NULL,
  version BIGINT NOT NULL DEFAULT 1,
  status TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE task_runs (
  run_id UUID PRIMARY KEY,
  task_id UUID NOT NULL REFERENCES tasks(task_id),
  partition_id INT NOT NULL,
  scheduled_at TIMESTAMPTZ NOT NULL,
  next_attempt_at TIMESTAMPTZ NOT NULL,
  schedule_version BIGINT NOT NULL DEFAULT 1,
  dispatch_generation BIGINT NOT NULL DEFAULT 0,
  status TEXT NOT NULL,
  attempt_count INT NOT NULL DEFAULT 0,
  worker_id TEXT,
  execution_token BIGINT NOT NULL DEFAULT 0,
  lease_expires_at TIMESTAMPTZ,
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  result_ref TEXT,
  error_message TEXT,
  UNIQUE(task_id, scheduled_at)
);
CREATE TABLE task_attempts (
  run_id UUID NOT NULL REFERENCES task_runs(run_id),
  attempt_number INT NOT NULL,
  execution_token BIGINT NOT NULL,
  worker_id TEXT NOT NULL,
  status TEXT NOT NULL,
  started_at TIMESTAMPTZ NOT NULL,
  completed_at TIMESTAMPTZ,
  error_message TEXT,
  PRIMARY KEY(run_id, attempt_number)
);
CREATE TABLE task_outbox (
  event_id UUID PRIMARY KEY,
  task_id UUID NOT NULL,
  run_id UUID NOT NULL,
  generation BIGINT NOT NULL,
  event_type TEXT NOT NULL,
  routing_key TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ,
  UNIQUE(run_id, generation, event_type)
);
CREATE INDEX pending_runs ON task_runs(partition_id, next_attempt_at, run_id)
  WHERE status IN ('READY', 'RETRY_WAIT');
CREATE INDEX expired_leases ON task_runs(partition_id, lease_expires_at)
  WHERE status = 'RUNNING';
CREATE INDEX recurring_due ON tasks(partition_id, next_run_at)
  WHERE status = 'ACTIVE' AND schedule_type = 'RECURRING';
CREATE INDEX run_history ON task_runs(task_id, scheduled_at DESC, run_id);
CREATE INDEX unpublished_events ON task_outbox(created_at, event_id)
  WHERE published_at IS NULL;
```

All related records are stored on the same physical database shard. Store immutable execution parameters or a versioned payload reference per run if editing a task must not alter an already scheduled execution. Schema is illustrative; production adds tenant constraints, state checks and retention policy. For outbox events use dispatch generation for dispatch events and schedule version for schedule-change events, with distinct event types.

### 4.2 Metadata at each level

| Layer | Example | Owner |
|---|---|---|
| Routing metadata | logical partition 17 -> RDS A | Database router/control plane |
| Assignment metadata | partition 17 -> dispatcher D1, lease L1 | etcd |
| Task definition | T101, cron, payload, retry policy | Task API |
| Execution state | R101, RUNNING, W7, token 2, lease expiry | Execution manager |
| Scheduling hint | Redis pending:17, R101:v3, due timestamp | Loader/dispatcher |
| Delivery state | RabbitMQ delivery tag, consumer, unacked message | Broker |
| Result data | S3 object reference | Worker/execution manager |

Redis entries and broker delivery tags are not authoritative task state. Delivery tags are channel-scoped. Worker tokens are per-run monotonic fencing values, not broker identifiers.

## 5. Lifecycle and recurring generation

```mermaid
stateDiagram-v2
    [*] --> READY
    READY --> QUEUED: durable dispatch intent
    QUEUED --> RUNNING: worker claim
    RUNNING --> SUCCEEDED: completion
    RUNNING --> RETRY_WAIT: retryable error or expired lease
    RETRY_WAIT --> QUEUED: retry due
    RUNNING --> FAILED: exhausted attempts
    READY --> CANCELLED
    QUEUED --> CANCELLED
    RETRY_WAIT --> CANCELLED
```

A recurring generator scans active task definitions with next_run_at inside a materialization horizon. In one local transaction lock the definition, insert the occurrence using the unique `(task_id, scheduled_at)` constraint, advance next_run_at and record a schedule event. Compute future occurrences from intended schedule, not completion time, to avoid drift. Bound catch-up batches after downtime. Define misfire policy (skip, catch up, coalesce), overlap policy (allow, skip, serialize) and daylight-saving behavior. Serialization requires a task-level guard in the same shard transaction; unique occurrence alone does not prevent overlapping distinct runs.

Cancellation of pending runs is conditional. Running tasks require cooperative cancellation and cannot undo already completed external side effects. Rescheduling increments schedule_version and emits a change event; old Redis hints become invalid. Define whether queued runs can be rescheduled; simplest policy permits only pending states.

## 6. PostgreSQL to Redis: schedule loaders

A loader owns a group of logical partitions and scans each owning database. Query pending and overdue work:

```sql
SELECT run_id, task_id, schedule_version, next_attempt_at
FROM task_runs
WHERE partition_id = :partition
  AND status IN ('READY', 'RETRY_WAIT')
  AND next_attempt_at <= now() + interval '15 minutes'
ORDER BY next_attempt_at, run_id
LIMIT 5000;
```

No lower time bound: overdue tasks must be recovered. Continue with keyset pagination `(next_attempt_at, run_id) > (:last_time, :last_id)` within a bounded scan, then restart next reconciliation cycle. This avoids starvation behind a fixed first page. Use a fixed horizon per scan. Concurrent changes can be picked up in the next cycle or via events.

A 15-minute look-ahead and 15-minute polling cadence are different. At 10:00 the loader reads through 10:15; a task submitted at 10:01 due at 10:03 would be missed until 10:15. Use transactional creation/change events for near-term insertion and periodic reconciliation (e.g. 30 seconds). Route these events through a separate schedule-event queue/consumer, not execution queues. Far-future tasks stay in PostgreSQL until they enter the horizon.

Redis sorted sets support ZADD O(log N), range retrieval O(log N + M), and single-member removal O(log N). Large sets use a dictionary and skip list; small sets may use compact encodings. Score is epoch milliseconds; member is a run ID plus schedule version.

```redis
ZADD scheduler:{17}:pending 1796000000000 R101:v3
ZRANGEBYSCORE scheduler:{17}:pending -inf 1796000000000 LIMIT 0 100
ZREM scheduler:{17}:pending R101:v3
```

Repeated insertion of the same version does not create another member. A stale loader can reinsert an already dispatched run; DB validation rejects it. A versioned member prevents stale ZREM from deleting a newer retry. A version must change whenever due time changes. Remove old versions after checking authoritative state. If Redis loses data, rebuild from pending rows; do not evict scheduling keys intentionally (use appropriate memory policy and capacity). Redis persistence/replicas reduce rebuild cost but are not the correctness guarantee.

## 7. Shards, Redis slots and partition ownership

```javascript
const partition = stableHash(taskId) % 128;
const redisKey = `scheduler:{${partition}}:pending`;
const database = routingMap[partition];
```

Three different concepts: logical partition (our application), physical RDS cluster (our routing map), Redis hash slot (Redis Cluster). Redis uses CRC16 of the key or hash tag modulo 16,384. It does not hash each sorted-set member independently. One giant sorted set cannot be distributed across primaries; create many keys.

```mermaid
flowchart TD
    H[Hash task ID modulo 128] --> P[Logical partition 17]
    P --> DB[(RDS A primary)]
    P --> K[Redis key scheduler partition 17]
    K --> SLOT[CRC16 hash slot]
    SLOT --> R[(Redis node B)]
    A[Dispatcher A owns partitions 0 to 31] --> K
    A --> DB
```

Example RDS A owns 0–42, B owns 43–85, C owns 86–127. Redis placement is independent. Four dispatchers own 0–31, 32–63, 64–95 and 96–127. A dispatcher can poll keys spanning many Redis nodes; a cluster-aware client caches slot mappings, routes requests and handles MOVED/ASK redirections. Use bounded parallelism and node-aware pipelining. No global merge is required: all due runs should be dispatched, unless strict ordering is a requirement.

```javascript
async function pollPartition(p) {
  const key = `scheduler:{${p}}:pending`;
  const members = await redis.zrangebyscore(
    key, '-inf', Date.now(), 'LIMIT', 0, 100);
  if (!members.length) return;
  const result = await dispatchBatch(routingMap[p], p, members);
  // Only after commit; exact versioned members, not bare run IDs.
  if (result.removable.length) await redis.zrem(key, ...result.removable);
}
```

Use a bounded worker pool over assigned partitions, prevent overlapping cycles and drain due batches fairly with backpressure. A DB error must not trigger removal. Classify stale/cancelled members separately from temporarily ineligible runs. If a dispatcher clock is ahead, DB time rejects premature dispatch; keep those hints. Synchronize clocks and monitor skew.

etcd can store partition -> owner + lease and publish assignment changes. A coordinator redistributes expired assignments when a dispatcher dies. Ownership is an efficiency mechanism: duplicate polls during rebalancing remain safe because database transitions are conditional. Database shard migration is different: it needs a fenced routing epoch, copy/catch-up and cutover protocol to prevent writes to two primaries. Do not simply change modulo 128 when adding servers.

## 8. Reliable dispatch: why Lua is not enough

Two dispatchers can read the same Redis member. A Lua script can atomically read and remove it, but if the dispatcher crashes before publishing, the notification is gone until reconciliation. Publishing before removal can cause duplicate messages. Redis Lua cannot execute SQL or make arbitrary network calls to RabbitMQ. It can atomically manipulate keys in one cluster slot; use `scheduler:{17}:pending` and `scheduler:{17}:processing` for same-slot operations. A processing set with claim expiry is an optional optimization, not a substitute for durable state.

Our chosen approach: read without removal, then authorize dispatch in PostgreSQL and create an outbox record atomically. Only after commit remove exact processed Redis members. No distributed transaction is required.

```mermaid
sequenceDiagram
    participant D as Dispatcher
    participant R as Redis
    participant P as RDS primary
    participant O as Outbox publisher
    participant Q as RabbitMQ
    D->>R: Read due members
    R-->>D: R101:v3, R102:v1
    D->>P: Begin, conditional update, insert outbox
    P-->>D: Commit accepted rows
    D->>R: Remove exact processed members
    O->>P: Read unpublished events
    O->>Q: Publish persistent message
    Q-->>O: Confirm
    O->>P: Mark published
```

A batch transaction can use a VALUES list of run IDs and versions (bind parameters rather than string concatenation):

```sql
WITH candidates(run_id, schedule_version) AS (
  VALUES (:id1::uuid, :v1::bigint), (:id2::uuid, :v2::bigint)
), accepted AS (
  UPDATE task_runs r
  SET status = 'QUEUED', dispatch_generation = dispatch_generation + 1
  FROM candidates c
  WHERE r.run_id = c.run_id
    AND r.partition_id = :partition
    AND r.schedule_version = c.schedule_version
    AND r.status IN ('READY', 'RETRY_WAIT')
    AND r.next_attempt_at <= now()
  RETURNING r.task_id, r.run_id, r.dispatch_generation
)
INSERT INTO task_outbox(event_id, task_id, run_id, generation,
                        event_type, routing_key, payload)
SELECT gen_random_uuid(), a.task_id, a.run_id, a.dispatch_generation,
       'DISPATCH', :routing_key,
       jsonb_build_object('taskId', a.task_id, 'runId', a.run_id,
                          'generation', a.dispatch_generation)
FROM accepted a
RETURNING run_id, generation;
```

For this example the batch has a common routing key derived from authoritative task/run configuration; mixed batches must derive it per row. Use PostgreSQL READ COMMITTED conditional update semantics and retry transient transaction errors. If two dispatchers compete, one wins and the other updates zero rows. A later retry has a new schedule version and dispatch generation, so old hints/messages cannot claim it.

The outbox publisher scans unpublished rows using bounded claims (e.g. short claim lease with SKIP LOCKED), publishes persistent messages to durable quorum queues, checks routing success (mandatory returns or equivalent) and waits for publisher confirms. Mark published only after confirmation. A crash after confirm but before marking creates duplicate delivery, which is expected. Avoid holding DB locks across slow broker calls. Reclaim abandoned publisher claims; archive published events. CDC is an alternative to polling. Monitor oldest unpublished event age.

## 9. Queue routing and execution ownership

RabbitMQ direct exchange `task.execution` binds routing keys `cpu.high`, `cpu.normal`, `gpu.normal` to separate durable quorum queues. Workers register consumers through AMQP connections/channels; broker tracks subscriptions and unacknowledged deliveries. Set prefetch to worker concurrency (e.g. two) and configure acknowledgment timeout for long-running jobs. Separate pools or weighted capacity prevent starvation; priority is not a global execution ordering guarantee.

```json
{
  "eventId": "E101",
  "taskId": "T101",
  "runId": "R101",
  "generation": 4,
  "resourceType": "CPU",
  "priority": "HIGH",
  "payloadRef": "s3://task-inputs/report-123"
}
```

A worker calls `POST /internal/task-runs/{runId}/claim` with task ID, generation and worker ID. Execution manager routes to the owning primary. Atomic claim:

```sql
UPDATE task_runs
SET status = 'RUNNING', worker_id = :worker,
    lease_expires_at = now() + interval '60 seconds',
    execution_token = execution_token + 1,
    attempt_count = attempt_count + 1,
    started_at = now()
WHERE run_id = :run_id AND task_id = :task_id
  AND status = 'QUEUED' AND dispatch_generation = :generation
RETURNING execution_token, attempt_count, lease_expires_at;
```

Insert attempt history in the same transaction. Only the winner executes. If claim fails because generation is obsolete, run terminal or another valid owner exists, acknowledge the redundant delivery after authoritative verification; lease recovery handles abandoned work. On DB unavailability do not acknowledge as a duplicate; retry with bounded backoff. The worker must not execute on an uncertain claim outcome; use a stable claim request identifier or read back authoritative ownership before proceeding.

Heartbeat every 20 seconds renews a 60-second lease, conditional on run, worker, token, generation, RUNNING status and unexpired lease. Use DB time for lease decisions. A hard task timeout is separate from a renewable lease; enforce a maximum execution deadline and cooperative cancellation.

```mermaid
sequenceDiagram
    participant Q as RabbitMQ
    participant W as Worker
    participant E as Execution manager
    participant P as PostgreSQL
    Q->>W: Deliver generation 4
    W->>E: Claim
    E->>P: Conditional claim + attempt insert
    P-->>E: Token 7 and lease
    E-->>W: Authorized
    loop While running
        W->>E: Heartbeat token 7
        E->>P: Conditional lease renewal
    end
    W->>E: Complete token 7
    E->>P: Commit run and attempt outcome
    E-->>W: Durable success
    W->>Q: Manual ACK
```

Completion API accepts result reference or failure details. Update run and attempt atomically, matching token, generation, worker and valid lease. Repeated completion requests return the already committed outcome if they match the same attempt; stale attempts cannot overwrite newer state. Store large results under attempt-specific S3 keys and publish the winning reference in DB; clean abandoned artifacts later.

If worker dies after DB commit but before ACK, redelivery observes terminal state and does not execute. If it dies before completion, lease recovery eventually schedules another attempt. If a worker loses its network but continues computing, another worker can take over after lease expiry. Token 8 fences token 7 from status updates. It does not stop old code from sending an email or charging a card. External systems must deduplicate using stable run ID + operation ID or enforce fencing; otherwise exactly-once side effects are impossible to guarantee. This is at-least-once execution with one recognized owner, not exactly-once physical execution.

## 10. Retries, recovery and status reporting

On retryable failure, atomically update the attempt to FAILED, run to RETRY_WAIT, increment schedule_version, set next_attempt_at, clear lease and insert a schedule event. Acknowledge the original delivery after commit. Loader inserts the new version into Redis. Delay = min(base × 2^(retry-1), cap), with jitter. Example base 10 seconds gives 10, 20, 40 seconds before jitter. Three retries permit four total attempts. Permanent errors or exhausted budget transition to FAILED and insert terminal DLQ event. The DLQ is an inspection/replay mechanism; replay should be an explicit new run or authorized state transition, not blind requeue.

Recovery service scans the expired-leases partial index on each primary. Conditional update checks the same token and expiry observed; a concurrent heartbeat or completion can win instead. Mark abandoned attempt, apply retry budget and create retry event atomically. Do not rely on broker redelivery alone: an expired worker may still hold a connection. Reconcile stuck QUEUED runs and outbox delivery state; re-publish the same generation when necessary under a bounded policy, not create a new execution blindly.

Synchronous status API is the default: worker -> execution manager -> DB commit -> ACK. At scale an asynchronous result queue can buffer and batch completion events. Persist the result event before ACK, deduplicate and validate token/generation in consumer, and ensure lease recovery does not incorrectly supersede a timely durable completion (define a completion acceptance protocol). It is not a drop-in change; eventual status visibility and lease races need explicit design.

## 11. Scaling RDS writes

Read replicas do not scale writes. Each lifecycle transition, attempt record and heartbeat is a write to the owning primary. Redis only reduces discovery reads. A stale read replica can miss a newly submitted run or reinsert an old hint; DB checks protect correctness, but replica lag affects lateness. Use primary for claims, cancellation, completion and lease recovery. Use replicas for history and optionally bounded-lag loader scans.

First optimize: batch bounded dispatch transactions and lease renewals, pool connections (PgBouncer/RDS Proxy), reduce progress writes (Redis), move logs/results to S3, tune indexes, WAL, autovacuum and storage IOPS. Batch renewals before safety margins expire; do not delay claims. PostgreSQL MVCC creates dead tuples under frequent updates; index changes can inhibit HOT updates. Monitor bloat and vacuum. Archive completed runs; time-based table partitioning can simplify retention but does not distribute writes across servers. PostgreSQL partitioned unique constraints must include partition keys, so adapt the schema/uniqueness strategy before adopting time partitions.

When one primary is insufficient, shard by task ID across independent RDS clusters. Keep task, runs, attempts and outbox colocated to preserve local transactions. Every message/API includes task ID or logical partition so routing does not require scatter-gather. Use stable virtual partitions and a cached versioned routing map. Each primary has its own HA standby and optional read replicas; choose durability/failover settings appropriate to accepted-task loss tolerance.

| Partition key | Benefit | Drawback |
|---|---|---|
| task ID | Uniform task distribution, local lifecycle transactions | User listing needs secondary read model; very hot task stays together |
| user/tenant ID | Easy user listing and isolation | Large tenant hotspot |
| run ID | Distributes high-volume executions | Task/run transactions may cross shards |
| due time | Easy time scans | Current time becomes hot partition |

Choose task ID for this design. A user-oriented read model maps user ID -> task IDs and shard IDs, updated via outbox events; eventual consistency acceptable for listing, not authorization. Use keyset pagination for per-task run history `(scheduled_at, run_id)`; cross-shard listings need a stable ordering and global cursor or buffered merge. Hot tenants need quotas and potentially finer-grained routing if one task dominates.

## 12. Failure matrix and guarantees

| Failure | Recovery / guarantee |
|---|---|
| Submission response lost | Idempotency key resolves retry to same task |
| Loader dies | Reassign partitions; next scan/event recovers |
| Redis loses data | Rebuild pending hints from DB |
| Dispatcher dies before commit | Pending row remains eligible |
| Dispatcher dies after commit | Outbox publishes; stale Redis hint rejected |
| Broker unavailable | Outbox retained, bounded retry/backpressure |
| Publisher dies after confirm | Duplicate message, generation-aware claim |
| Worker crashes before completion | Lease recovery, retry budget |
| Worker reports stale completion | Token/generation/lease check rejects |
| DB primary fails | HA failover; retry uncertain transactions idempotently |
| etcd unavailable | Avoid unsafe reassignment; existing DB guards still protect transitions |
| Worker pool saturated | Queue backlog, scale by age/resource, enforce quotas |

Guarantees depend on durable DB commits, safe failover, broker configuration, continued recovery and idempotent external operations. A lease cannot prove a worker is dead. Redis Lua is atomic only within Redis, and even Redis atomic execution is not cross-system durability. Outbox ensures durable intent, not exactly-once publication.

## 13. Monitoring and operational controls

Track due-to-dispatch and due-to-start latency separately, p95/p99, oldest overdue run, loader scan lag, Redis memory and hot keys, outbox age, queue depth/oldest age/unacked count, worker utilization, duration, success/retry/DLQ rate, expired leases, DB lock waits/WAL/IOPS/vacuum and replica lag. Alert on sustained scheduling lag and growing backlog rather than queue length alone. Scale worker pools by resource and queue age; throttle submissions and retries during downstream outages. Add tenant quotas, payload size limits, authentication, least-privilege worker credentials and sandboxing for untrusted task code. Retain audit logs and clean old outbox, attempts and result objects according to policy.

## 14. Interview follow-ups and presentation

| Question | Answer |
|---|---|
| Why not poll DB directly? | Start there with indexed due queries and SKIP LOCKED inside outbox transaction; Redis reduces repeated discovery reads at scale. |
| Why not one Redis sorted set? | One key lives in one slot/primary; partition into many keys. |
| Who polls Redis? | Dispatcher cluster, assigned logical partitions, cluster-aware client. |
| Can Lua update RDS? | No; DB transaction is the authoritative boundary. |
| Can two loaders insert same run? | Same versioned member is idempotent; stale versions rejected. |
| Does every poll write DB? | Only nonempty batches; state changes remain necessary. |
| Why outbox? | Avoid lost dispatch intent across DB and broker. |
| Why token plus lease? | Lease enables recovery; token rejects stale owners. |
| Exactly once? | No general guarantee; idempotency/fencing at side-effect destination. |
| Why task-ID sharding? | Colocate related state, spread writes across primaries. |
| What about immediate tasks? | Event-driven insertion plus reconciliation, not 15-minute polling. |

45-minute walkthrough: 0–5 clarify scheduling accuracy, recurring semantics and guarantees; 5–10 estimate workload; 10–17 draw simple API/DB/queue/worker architecture and schema; 17–25 add Redis and partition routing; 25–33 explain outbox and worker lease/fencing; 33–39 scale DB writes and recover failures; 39–45 discuss retries, monitoring and trade-offs.

## 15. References and final mental model

- [PostgreSQL partial indexes](https://www.postgresql.org/docs/current/indexes-partial.html)
- [PostgreSQL SELECT locking clauses](https://www.postgresql.org/docs/current/sql-select.html)
- [Redis Cluster specification](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)
- [Redis sorted sets](https://redis.io/docs/latest/develop/data-types/sorted-sets/)
- [RabbitMQ confirms and acknowledgments](https://www.rabbitmq.com/docs/confirms)
- [RabbitMQ quorum queues](https://www.rabbitmq.com/docs/quorum-queues)

Redis discovers due work. PostgreSQL authorizes it. The outbox preserves dispatch intent. RabbitMQ delivers it. Workers execute it. Leases recover abandoned work; fencing and idempotency protect against stale owners and duplicate effects. The design is an interview-level reference architecture, not a formally verified protocol. Polling intervals, shard counts and capacity assumptions require workload-specific validation.

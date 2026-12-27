---
status: draft
title: Distributed Sharded Counter — Interview Deep Dive
tags:
  - distributed-systems
  - redis
  - counters
---

# Distributed Sharded Counter — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

## 1. Scope and requirements

Design counters for social-media likes, with a durable user-tweet relationship and a scalable displayed count. A user can like once, unlike and like again. Support concurrent requests, retries, viral tweets, count reads, dynamic expansion/contraction and recovery. A successful like acknowledges the relationship transaction; the displayed count can lag. Target five-second aggregation under normal load, not a hard freshness guarantee. No globally linearizable count or financial correctness requirement. Views may use a different, approximate source of truth; do not apply this design to inventory or balances without stronger coordination.

## 2. Capacity and intuition

A single Redis `INCR` is atomic and fast, but a key is owned by one primary. Adding nodes does not split that key. Split the logical count into independently writable signed partial values. Aggregate asynchronously to avoid reading all shards on every user request.

Illustrative workload: 100K committed changes/sec for one viral tweet, one million count reads/sec, 64 counter shards, 64 Kafka partitions, 16 PostgreSQL primaries, eight participating Redis primaries. Uniform distribution gives 6250 relationship changes/sec per DB primary, 1562.5 events/sec per Kafka partition and logical counter shard, and 12,500 counter updates/sec per Redis primary. Each update also incurs dedup and dirty marking; database outbox, indexes and replication amplify writes. At 200 bytes/event, Kafka receives 20 MB/sec before overhead and replication, or 1.728 TB/day at sustained peak. Seven days would be 12.096 TB before replication. These are illustrative decimal units; benchmark actual workload.

A five-second aggregation interval reads 64 keys per cycle for this counter (12.8 key reads/sec) and publishes 0.2 totals/sec. If one billion counters exist but only 100K are dirty per cycle, with 16 shards on average, scanning everything would require 3.2 billion key reads/sec versus 320K with dirty tracking. Coalescing matters as much as sharding. A million reads/sec requires local caching and potentially replicated read keys; four copies alone are not necessarily sufficient.

## 3. Reference architecture

```mermaid
flowchart TD
    U[Client] --> API[Like API cluster]
    API --> PG[(Sharded PostgreSQL relationships and outbox)]
    PG --> CDC[Debezium]
    CDC --> K[Kafka likes.changes]
    K --> W[Counter consumer group]
    W --> R[(Redis Cluster partial counters / dedup / dirty sets)]
    R --> D[Dirty bucket processors]
    D --> Q[Kafka aggregation requests]
    Q --> A[Aggregation consumer group]
    A -->|Parallel shard reads| R
    A --> C[(Cassandra durable totals)]
    A --> RC[(Redis aggregate cache)]
    U --> READ[Tweet read service / local cache]
    READ --> RC
    READ --> C
    M[Counter manager] --> CFG[(PostgreSQL configuration)]
    CFG -.-> W
    CFG -.-> A
    E[etcd] -.-> D
    MON[Prometheus / Grafana] -.-> M
```

| Component | Choice and rationale |
|---|---|
| Relationship store | Sharded PostgreSQL: uniqueness, transactions, outbox |
| Event transport | Debezium + Kafka: durable replayable change stream |
| Partial counts | Redis Cluster: atomic signed increments and local Lua operations |
| Dirty registry | Redis Sets: deduplicated work discovery |
| Aggregate storage | Cassandra: key-oriented absolute total reads/writes across many tweets |
| Read acceleration | Redis + process-local cache: low latency |
| Control plane | PostgreSQL configuration, etcd leases for bucket processors |
| Monitoring | Prometheus and Grafana |

Start with PostgreSQL and one Redis counter if load is small. Cassandra is useful at large aggregate cardinality, not mandatory. Redis is derived state, not a durable ledger. This is a proposed architecture, not Twitter's proprietary implementation.

## 4. APIs and durable data model

`PUT /tweets/T101/like` and `DELETE /tweets/T101/like` use authenticated user identity. Return relationship state and version. `GET /tweets/T101/counts` returns e.g. `{"likes":3600,"aggregationVersion":42,"aggregatedAt":"2026-01-01T10:00:00Z"}`. A client can immediately display its own liked state independently of the total. Use request idempotency keys or expected relationship versions if delayed retries must not undo later user actions.

```sql
CREATE TABLE tweet_likes (
    tweet_id UUID NOT NULL,
    user_id UUID NOT NULL,
    liked_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tweet_id, user_id)
);
CREATE TABLE like_outbox (
    event_id UUID PRIMARY KEY,
    tweet_id UUID NOT NULL,
    user_id UUID NOT NULL,
    delta SMALLINT NOT NULL CHECK (delta IN (-1,1)),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Both tables live on the same owning PostgreSQL shard. A like transaction can use:

```sql
WITH changed AS (
    INSERT INTO tweet_likes VALUES (:tweet_id, :user_id, now())
    ON CONFLICT (tweet_id, user_id) DO NOTHING
    RETURNING tweet_id, user_id
)
INSERT INTO like_outbox(event_id, tweet_id, user_id, delta)
SELECT :event_id, tweet_id, user_id, 1 FROM changed;
```

For unlike, use `DELETE ... WHERE tweet_id = :tweet_id AND user_id = :user_id RETURNING tweet_id,user_id` in the CTE and insert delta -1. The unique relationship prevents concurrent duplicate inserts. A no-op produces no event. For stronger request semantics, keep an idempotency record or a versioned relationship including an unliked tombstone, updated in the same transaction. Outbox cleanup must respect CDC progress and retention. Direct CDC of relationship changes is another option; choose one source, not both, to avoid double counting.

Event example (IDs abbreviated for readability):

```json
{"eventId":"E101","tweetId":"T101","userId":"U1","delta":1}
```

Use stable event IDs across CDC retries. Debezium outbox routing publishes committed events; configure the Kafka key explicitly. Initial snapshots and delete tombstones must not be mistaken for new likes. If using relationship versions, preserve them across unlike/re-like transitions.

## 5. All partitioning layers

| Layer | Partitioning / ownership | Reason |
|---|---|---|
| Relationship DB | hash(tweetId,userId) % 128 logical buckets | Spread writes even for viral tweet |
| DB placement | logical bucket to writable RDS cluster | Scale writes independently of logical identity |
| Kafka likes.changes | tweetId:userId | Preserve relationship order under stable routing |
| Counter shard | hash(eventId) within recorded generation | Spread independent deltas |
| Redis storage bucket | hash(counterId,shardId) % 128 | Colocate atomic operations |
| Redis physical slot | CRC16(bucket tag) % 16384 | Redis-managed placement |
| Dirty set | storage bucket | Avoid global or per-viral-tweet dirty hotspot |
| Dirty processors | assigned storage buckets | Avoid redundant polling |
| Aggregation requests | counterId | Coalesce and serialize per counter |
| Aggregation worker | Kafka consumer group partition assignment | Parallel processing across counters |
| Cassandra | tweetId partition, counter_type clustering | Efficient total lookup |
| Config DB | counterId if sharded | Atomic configuration changes |
| Aggregate cache | counterId + copy suffix | Spread identical read copies |

The logical DB bucket, Kafka partition, counter shard and Redis slot are independent. The application need not align them. A DB routing map assigns logical buckets to physical PostgreSQL clusters, each with a writable primary and replicas. Read replicas do not increase write capacity. Migration requires fenced ownership and controlled cutover. The relationship key gives direct membership queries; listing all likes for a tweet or user requires fan-out or an additional read model.

Kafka keying by tweet ID would funnel a viral tweet into one partition. Relationship keying spreads users while preserving ordering within a stable partition. Adding Kafka partitions can remap keys; use a controlled migration if ordering matters. Consumer parallelism is bounded by partitions in a group. A second aggregation topic can use counter ID because notifications have already been coalesced: 64 dirty buckets every five seconds produce at most about 13 notifications/sec for a tweet before retries, not 100K/sec.

### Worked routing example

```mermaid
flowchart LR
    E[Like T101 U501 / E901] --> DB[DB bucket 17]
    DB --> K[Kafka partition 25]
    K --> S[Counter shard S7]
    S --> B[Redis bucket 42]
    B --> R[Redis hash slot / node B]
    R --> D[Dirty bucket 42]
    D --> A[Aggregation partition 12]
    A --> C[Cassandra T101]
```

Hash outputs are illustrative. Redis clients cache slot-to-node mappings and handle MOVED/ASK redirects. Adding a Redis node moves slots, not application counter identities. Adding logical counter shards does not create more physical capacity unless placement distributes the load.

## 6. Counter writes and event idempotency

Random and round-robin selection can distribute writes but a retry must reuse its original route. Hashing event ID is deterministic only while the routing generation is fixed. Store or durably derive the event's generation and shard; do not recompute using the latest shard count after a timeout. One implementation is a durable routed-event stage that records the chosen route before any Redis mutation, with stable event-ID deduplication at that stage. This adds storage/processing overhead; a stream processor with durable state is an alternative.

Counter keys use bucket hash tags, not a shared tweet tag:

```text
counter:{bucket17}:T101:likes:S3
meta:{bucket17}:T101:likes:S3
dedup:{bucket17}:E101
dirty:{bucket17}:active
```

All keys in one Lua operation must share a Redis slot. Different shards should be placed across buckets and physical primaries. Monitor collisions and skew. A simplified script:

```lua
-- KEYS: count, dedup, dirty, shard metadata
-- ARGV: delta, TTL seconds, counter ID, shard generation
if redis.call('EXISTS', KEYS[2]) == 1 then
    return 'ALREADY_APPLIED'
end
if redis.call('HGET', KEYS[4], 'state') ~= 'ACTIVE' or
   redis.call('HGET', KEYS[4], 'generation') ~= ARGV[4] then
    return 'FENCED'
end
redis.call('INCRBY', KEYS[1], ARGV[1])
redis.call('SADD', KEYS[3], ARGV[3])
redis.call('SET', KEYS[2], '1', 'EX', ARGV[2])
return 'APPLIED'
```

This is illustrative: validate key types, integer ranges and arguments before mutation. Lua prevents interleaving but does not roll back earlier commands after a runtime error. Use non-evicting counter storage and monitor memory; handle ambiguous outcomes through reconciliation. Redis asynchronous replication and persistence settings do not guarantee every acknowledged update survives failover.

```mermaid
sequenceDiagram
    participant U as Client
    participant P as PostgreSQL
    participant K as Kafka
    participant W as Consumer
    participant R as Redis
    U->>P: Relationship change + outbox transaction
    P-->>U: Committed relationship
    P->>K: CDC event
    K->>W: Deliver event E101
    W->>R: Check marker, fence, increment, mark dirty
    R-->>W: Applied or already applied
    W->>K: Commit contiguous processed offset
```

If consumer crashes after Redis success but before Kafka commit, replay checks the same marker. Kafka exactly-once transactions do not encompass arbitrary Redis writes. TTL markers are bounded: at 100K events/sec and one-hour TTL there may be 360 million markers, a significant memory cost. Size retention for expected retries, or use durable stream state with compact checkpoints and reconciliation. Never claim unconditional exactly-once effects.

A like can increment S1 and unlike decrement S3. Example `[10,20,30,0]` becomes `[10,21,30,0]`, then `[10,21,30,-1]`. Total returns to 60. Negative partial values are allowed; clamping them to zero corrupts totals. The relationship is authoritative even if an asynchronous count briefly looks inconsistent.

## 7. Dirty counter registry

A Redis Set contains unique counter IDs. Every successful delta marks its local bucket dirty. One global set or one set per tweet hash would create another hotspot. Bucket-local dirty marking is atomic with the counter update and dedup marker under normal script execution.

A naive aggregator reads total 100, a writer increments to 101 and adds an already-present dirty ID, then the aggregator publishes 100 and removes the ID. The new notification disappears. Double buffering solves this race:

```mermaid
flowchart TD
    W[Counter updates] --> A[Active set]
    A -->|Rotate atomically when processing empty| P[Processing set]
    P --> D[Dirty processor]
    D -->|Durable publish confirm| K[Kafka requests]
    K --> G[Aggregation owner]
    W --> N[New active set]
    N -->|Next cycle| P
```

Use `dirty:{bucket17}:active` and `dirty:{bucket17}:processing`. A same-slot Lua rotation checks processing is absent, then renames active to processing if active exists. Never overwrite unfinished work. Read processing in bounded batches (e.g. SSCAN with duplicate tolerance). Publish requests with counter ID, bucket and batch ID; clear acknowledged entries only after durable Kafka handoff. Protect batch identity and ownership so a stale processor cannot clear a newer batch. A crash before confirmation leaves work to retry; a crash after confirmation can duplicate requests. A Redis Sorted Set is an alternative if scheduling by next eligible refresh is needed.

Assign 128 buckets across four processors, 32 each. etcd leases coordinate ownership and reassignment; storage-side batch fencing protects against expired owners. Kafka aggregation workers coalesce notifications by counter ID in a bounded time window. Keep pending requests durable or uncommitted until the corresponding total is published; do not commit offsets past unfinished work. Duplicate requests may cause extra work but must not add to the total.

## 8. Aggregation consistency and publication

The aggregator reads one coherent configuration version containing base count and included shards, then reads those shards in parallel using a cluster-aware client. Group commands by node or use bounded parallel GETs; a cross-slot MGET is not generally supported. A missing expected shard is an error/recovery signal, not automatically zero. Newly created shards are explicitly initialized.

```javascript
async function aggregate(counterId) {
    const config = await getConfig(counterId);
    const values = await readAllIncludedShards(config);
    const total = values.reduce((sum, v) => sum + BigInt(v),
                                BigInt(config.baseCount));
    // Publication must enforce the current generation and owner epoch.
    await publishIfCurrent(counterId, config, total);
}
```

The reads are not a global atomic snapshot. If S0=100 and S1=200, reading S0 before two increments and S1 after them gives 301 while the current total is 302. With signed deltas a mixed-time total may not correspond to any exact instant. This is acceptable for eventually consistent likes; subsequent dirty cycles repair it. Strict snapshots require coordinated barriers or a different storage design.

Publish absolute totals, not deltas. Assign a monotonically ordered publication version using fenced aggregation ownership (e.g. durable owner epoch plus sequence). Reject stale generations and stale publications at the destination, not merely in the worker. A configuration change during a read should trigger retry or rejection. Serialize publication per counter and retain old keys until old readers are safe.

```sql
CREATE TABLE tweet_counters (
    tweet_id UUID,
    counter_type TEXT,
    total BIGINT,
    aggregation_version BIGINT,
    aggregated_at TIMESTAMP,
    PRIMARY KEY ((tweet_id), counter_type)
);
```

Cassandra stores ordinary BIGINT absolute totals, not native counter columns. Use conditional version updates (LWT, including conditional initialization) or a carefully designed ordered single-writer protocol with fencing. LWT has a cost; aggregate writes are low-frequency per counter. Publish durable total before updating cache copies, with retry/reconciliation for failed cache writes. Cache versions must reject older writes too. Cassandra partitioning by tweet ID is fine here because individual likes are not written to this table. A hot read can still overload it without caching.

## 9. Configuration and dynamic shard sizing

```sql
CREATE TABLE counter_config (
    counter_id TEXT PRIMARY KEY,
    generation BIGINT NOT NULL,
    base_count BIGINT NOT NULL DEFAULT 0,
    active_shards JSONB NOT NULL,
    included_shards JSONB NOT NULL,
    aggregation_interval_ms INT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
```

Each shard descriptor includes a stable shard ID, storage bucket, shard generation and lifecycle state. Store a durable migration record with migration ID, phase and frozen contributions. Counter manager owns config; consumers and aggregators cache it and receive versioned notifications. Config writes are infrequent; shard by counter ID only when necessary. Do not query the config DB for every like.

Total = base count + sum of included shard contributions. Start cold counters with one shard, create more when needed. Estimate required shards as ceil(write rate / measured safe shard rate). At 90K/sec and 5K/sec target, 18 shards are indicated; physical node saturation and placement may require more capacity. Example policy: scale up after 30 seconds above 80% utilization, scale down after 30 minutes below 30%, with cooldown. These are illustrative, not universal thresholds.

### Expansion

Four shards `[100,200,300,400]` total 1000. Add four zero-valued shards, initialize their metadata and publish the expanded included list before routing new writes. Existing values do not move. Old routed events retain their original route. Aggregators must see the correct configuration and reject stale publications. Expansion increases future distribution, not historical values.

### Contraction

Eight shards `[100,200,300,400,500,600,700,800]` total 3600. First stop routing new events to S4–S7, but keep them included. This alone reduces active writes, not read/storage overhead. To reclaim them, consolidate their frozen contribution 2600 into the base count.

```mermaid
stateDiagram-v2
    [*] --> Active
    Active --> Draining: Stop new routing
    Draining --> Frozen: Resolve in-flight events and fence
    Frozen --> Consolidated: Commit base and included list
    Consolidated --> Removed: Readers and retries safe
    Removed --> [*]
```

1. Record migration intent durably and publish new routing for new events.
2. Drain previously routed events using a controlled stream barrier or pause and drain the affected routing stage. Keep old routes and dedup records for unresolved events.
3. Fence retiring shards at storage level; capture frozen values. Do not merely rely on cached config expiry. A failed/ambiguous write must be resolved before rerouting. Redis failover during migration requires verification or rebuild before proceeding.
4. In one PostgreSQL transaction, conditionally advance generation, add frozen contributions to base count, exclude retired shards and mark migration committed. Migration ID prevents applying the same consolidation twice.
5. Publish configuration; reject old aggregation publications. Mark the counter dirty even if no new likes arrive.
6. Garbage collect old keys only after readers and retry dependencies are safe. Keep a tombstone or generation guard to reject stale writers; never reuse shard identity without a new generation.

The final base is 2600 and active sum 1000, total 3600. Concurrent writes to retained shards are fine for eventual aggregation. The protocol assumes a reliable drain and deduplication boundary; Redis TTL markers alone cannot prove an old event was never applied. For an interview, prefer deferring contraction if that boundary cannot be established. A durable stream-processing implementation with checkpointed routing is a stronger alternative.

## 10. Read path and hot read keys

Read service checks a short-lived process-local cache, then Redis aggregate, then Cassandra. Return count with timestamp and version. On a cache miss, coalesce concurrent fetches. Use TTL jitter and bounded stale serving where allowed. Do not fan out to all counter shards on every read. The user's own liked state comes from the authoritative relationship path.

For exceptionally popular tweets, replicate the total into multiple Redis keys without a common hash tag:

```text
aggregate:T101:likes:copy:0 -> {total:3600,version:42}
aggregate:T101:likes:copy:1 -> {total:3600,version:42}
```

Choose one copy randomly or by load. These are identical read copies, not partial write shards. Never sum them. Publication updates each copy conditionally by version; copies may briefly disagree. Local caching, Redis replica reads (with lag tolerance) and CDN caching of public content are complementary. Avoid serving private relationship state through public caches. Cache TTL is a freshness/eviction policy, not a durability guarantee.

## 11. Recovery and reconciliation

A durable total of one million and a lost Redis total of 1.2 million do not tell us which Kafka events are already reflected in the durable total. Replaying seven days of events on top of one million can double count. A mixed-time aggregate is not a consistent checkpoint.

Preferred recovery for this derived-state design: build a new counter generation from a consistent snapshot of authoritative relationships plus a CDC tail. For sharded PostgreSQL, obtain a consistent snapshot and matching WAL/CDC position for each source shard; coordinate source migration so each relationship is counted once. Capture changes after each snapshot boundary, buffer or retain them, build counts in a separate namespace, apply each tail change once, catch up to a defined barrier, and atomically switch routing/publication to the new generation. Initialize base count and included shards together. Keep serving the last known aggregate with a stale indicator if acceptable. Rebuild dirty state and dedup/routing state as needed; never blindly reuse old offsets against empty Redis.

A faster alternative uses a durable processing checkpoint containing partial counts, routing generation and corresponding per-partition offsets from a consistent cut. Restore those together and replay after the cut. Kafka Streams with transactional state/changelog and output can provide durable processing state; Redis can then be a materialized read view updated with absolute versioned values. This is a stronger alternative when bounded Redis deduplication is insufficient.

| Failure | Handling |
|---|---|
| API timeout | Retry with request identity/version; unique relationship constraint |
| CDC outage | Resume from durable position; monitor WAL retention |
| Consumer crash after update | Replay with same route and dedup marker |
| Redis failover loses updates | Detect drift, rebuild or reconcile from source |
| Dirty processor crash | Resume processing set; confirmed handoff before removal |
| Aggregator crash | Recover pending requests; absolute versioned publication |
| Old aggregator resumes | Destination rejects stale epoch/version |
| Retired shard receives write | Storage fence; resolve ambiguous event before reroute |
| Cache update fails | Retry from durable aggregate; TTL fallback |
| Kafka retention exceeded | Rebuild from source snapshot rather than guessing |

Periodic reconciliation compares derived totals with source counts for selected counters and triggers repair. Full exact counting is expensive across DB shards; schedule it selectively or during recovery. Avoid overwriting live totals with an unfenced reconciliation result.

## 12. Monitoring and trade-offs

Track relationship write QPS, conflicts, DB WAL/CDC lag, Kafka lag per partition, consumer throughput, Redis CPU/latency/memory/evictions, shard and bucket skew, dedup memory, dirty backlog age, aggregation duration and freshness, cache hit rate, stale publication rejections, drift, resharding failures and recovery time. Alert on freshness SLO breaches, not just infrastructure health. Avoid unbounded per-tweet metric labels; use sampled heavy hitters or top-N tracking.

| Decision | Benefit | Cost |
|---|---|---|
| Write sharding | Higher write parallelism | More aggregation work |
| CDC/outbox | Durable source changes | Lag and duplicate delivery |
| Redis derived state | Fast updates | Recovery and bounded dedup |
| Dirty sets | Avoid full scans | Rotation and handoff protocol |
| Periodic aggregation | Cheap reads | Stale/mixed-time totals |
| Read copies | Hot read distribution | Publication fan-out |
| Dynamic contraction | Lower storage/read overhead | Fencing and migration complexity |

Alternatives: direct DB count for small workloads; durable database partial counters with transactional dedup for stronger persistence; Kafka Streams for durable incremental aggregation; approximate sketches for unique visitors (not exact likes). Choose based on accuracy, latency and operational cost.

## 13. Interview walkthrough (45 minutes)

| Minutes | Discussion |
|---|---|
| 0–5 | Clarify semantics, freshness and scale |
| 5–10 | Single counter, hot key and capacity |
| 10–18 | Relationship schema, CDC, Kafka and partitioning |
| 18–25 | Redis keys, Lua, retry and deduplication |
| 25–32 | Dirty sets, aggregation and read cache |
| 32–39 | Dynamic expansion/contraction and fencing |
| 39–45 | Recovery, monitoring and trade-offs |

### Common follow-ups

- **Why not hash by tweet ID everywhere?** Viral traffic would overload one DB/Kafka partition. Group only operations that need ordering or coordination.
- **Must unlike use the same shard?** No, signed deltas commute; only the total matters.
- **Why not scan all counters?** Dirty tracking reduces work to changed counters.
- **Why double buffer?** Removing a dirty ID after aggregation can erase a concurrent update notification.
- **Can Lua update PostgreSQL?** No; its atomicity is local to Redis and same-slot keys.
- **Can Kafka guarantee exactly-once Redis increments?** No; external sink idempotency and recovery are required.
- **How do you shrink shards?** Stop routing, drain, fence, fold frozen values into base, publish atomically, then reclaim.
- **What if the aggregate is a hot key?** Local caches and identical read copies, not more partial write shards.
- **Can we replay from the last displayed total?** Not without matching source positions and consistent state.

## 14. References and final mental model

- [Redis Cluster specification](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)
- [Redis scripting](https://redis.io/docs/latest/develop/programmability/eval-intro/)
- [Kafka documentation](https://kafka.apache.org/documentation/)
- [Debezium outbox event router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)
- [PostgreSQL INSERT](https://www.postgresql.org/docs/current/sql-insert.html)
- [Cassandra documentation](https://cassandra.apache.org/doc/latest/)

Distribute independent writes; colocate operations that require atomicity; coalesce before grouping by a hot logical key. PostgreSQL owns user intent, Kafka transports changes, Redis stores partial contributions, dirty sets discover aggregation work, Cassandra persists displayed totals, and the control plane manages shard lifecycle. The proposed protocols are interview-level designs; production implementation requires benchmarking and failure testing, especially for durable event routing and contraction.

Return to [Quick Revision](quick-revision.md).

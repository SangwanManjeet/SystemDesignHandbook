---
status: draft
title: Distributed Sharded Counter — Quick Revision
tags:
  - distributed-systems
  - redis
  - counters
---

# Distributed Sharded Counter — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## 1. Requirements

Design scalable like/unlike counters for tweets, including viral tweets receiving 100K changes/sec. Each user can like a tweet once, unlike it and like it again. The relationship is durable; displayed totals are eventually consistent (target freshness five seconds under normal load). Support dynamic shard sizing, retries and recovery. Strict financial counters and globally linearizable reads are out of scope.

## 2. Architecture

```mermaid
flowchart TD
    U[Clients] --> API[Like API]
    API --> PG[(Sharded PostgreSQL: relationships and outbox)]
    PG --> CDC[Debezium CDC]
    CDC --> K[Kafka: likes.changes]
    K --> W[Counter consumers]
    W --> R[(Redis Cluster: partial counts and dirty sets)]
    R --> D[Dirty bucket processors]
    D --> Q[Kafka: aggregation requests]
    Q --> A[Aggregation workers]
    A -->|Read partial counts| R
    A --> C[(Cassandra: versioned totals)]
    A --> RC[(Redis: aggregate cache)]
    U --> READ[Tweet read service / local cache]
    READ --> RC
    READ --> C
    M[Counter manager] --> CFG[(PostgreSQL: configuration)]
    CFG -.-> W
    CFG -.-> A
    E[etcd: bucket ownership] -.-> D
    P[Prometheus / Grafana] -.-> M
```

PostgreSQL is the source of truth; Redis counters and Cassandra totals are derived. Kafka provides durable asynchronous delivery, not automatic exactly-once Redis updates.

## 3. Data model and APIs

`PUT /tweets/{tweetId}/like` and `DELETE /tweets/{tweetId}/like` set the relationship state. `GET /tweets/{tweetId}/counts` returns a total and aggregation timestamp. The write response confirms the relationship, not immediate count visibility.

| Storage | Key | Value |
|---|---|---|
| PostgreSQL relationships | `(tweet_id,user_id)` | liked_at |
| PostgreSQL outbox | event_id | relationship, delta, source version |
| PostgreSQL config | counter_id | generation, active/retired shards, base count |
| Redis counter | `counter:{bucket17}:T101:S3` | signed integer |
| Redis dedup | `dedup:{bucket17}:E101` | processed marker, bounded TTL |
| Redis dirty sets | `dirty:{bucket17}:active` / `processing` | counter IDs |
| Cassandra | `(tweet_id), counter_type` | total, publication version, timestamp |
| Redis aggregate | `aggregate:T101:likes:copy:0` | total, version, timestamp |

## 4. All partitioning decisions

| Layer | Routing key | Why |
|---|---|---|
| PostgreSQL relationship | hash(tweetId,userId) | Avoid viral tweet hotspot; preserve uniqueness |
| Kafka raw changes | tweetId:userId | Relationship ordering with stable routing |
| Logical counter | hash(eventId) within routing generation | Spread independent deltas; stable retries |
| Redis storage bucket | hash(counterId,shardId) % 128 | Colocate related keys, distribute shards |
| Redis physical slot | CRC16(hash tag) % 16384 | Cluster client routes to primary |
| Dirty sets/processors | storage bucket | Local atomic marking; independent polling |
| Kafka aggregation requests | counterId | Coalesce low-volume notifications |
| Aggregation workers | Kafka partition ownership | Serialize publication per counter |
| Cassandra totals | tweetId | One low-rate aggregate per type |
| Configuration | counterId | Consistent configuration updates |
| Read copies | random copy suffix | Spread reads of identical totals |

Logical shards are not physical nodes. Multiple shards can share a Redis primary. Never use a common tweet-ID hash tag for every write shard.

## 5. Write path and correctness

1. API atomically inserts the relationship with `ON CONFLICT DO NOTHING` or deletes it with `RETURNING`. Only actual state changes produce an outbox event in the same transaction.
2. Debezium publishes committed outbox events to Kafka. Consumers select a counter shard using a stable event routing decision (including generation).
3. A Redis Lua script checks the event marker, validates shard state, applies `INCRBY`, records deduplication and marks the local dirty set. All keys share the bucket hash tag.
4. Commit Kafka offset only after successful processing; commit only contiguous completed offsets per partition.

Atomic increments are not idempotent. A crash after Redis update but before offset commit causes replay. TTL deduplication protects only within its retention window; Redis failover can also lose acknowledged derived state. Reconcile against durable relationships. Delayed API retries across an unlike/re-like need request IDs or conditional versions, not just uniqueness.

## 6. Dirty counters and aggregation

Never scan all tweets. Writers mark changed counter IDs in partitioned Redis Sets. Duplicate IDs collapse automatically. A single global dirty set would itself become a hot key.

```mermaid
flowchart LR
    W[Writers] --> A[Active dirty set]
    A -->|Atomic rotation if processing empty| P[Processing set]
    P -->|Confirmed durable handoff| K[Kafka aggregation requests]
    K --> G[Coalesce by counter ID]
    G --> S[Read shards and publish absolute total]
    W --> N[New active set during processing]
```

Double buffering prevents lost notifications when a new update arrives while an older batch is being aggregated. Never overwrite an unfinished processing set. Clear it only after confirmed handoff; duplicates are safe. Aggregation workers retain pending work until publication succeeds and use fenced/versioned writes. Read all included shards in parallel; no global atomic snapshot is promised. A later cycle repairs transient mixed-time totals.

## 7. Dynamic resharding

Total = base count + sum of all included shards. Individual shards may be negative; only the sum has business meaning. A like and unlike need not target the same shard.

```mermaid
flowchart TD
    A[8 active shards] --> B[Route new events to 4 shards]
    B --> C[Fence and drain retiring shards]
    C --> D[Read frozen contributions]
    D --> E[Commit base count and included list together]
    E --> F[Retain old keys until readers and retries safe]
    F --> G[Delete retired keys]
```

Expansion: add zero-valued shards, publish configuration, route new events to them. Contraction: stop new routing to retiring shards, resolve in-flight events, freeze writes, fold frozen values into durable base count, publish the new included list atomically. Example: values 100 through 800 total 3600; retire S4–S7 (2600), keep S0–S3 (1000), base becomes 2600. Do not reroute an ambiguously applied event without deduplication proof. Use generation-aware routing, storage-enforced fencing and a controlled cutover. Old readers must finish or retry before cleanup.

## 8. Read path, scaling and recovery

Read local cache first, then Redis aggregate, then Cassandra on miss. Use short TTLs and request coalescing. Hot totals can be replicated into multiple keys with different slots; read any one copy, never sum copies. Publish absolute totals with versions, not increments. Cache copies can temporarily differ.

At 100K events/sec, 64 Kafka partitions average 1563 events/sec each; 64 logical counter shards average 1563 updates/sec each. Eight participating Redis primaries average 12,500 updates/sec each, excluding other commands. Five-second aggregation reads 64 shard keys per cycle and writes one durable total. These are workload estimates, not benchmark results.

| Failure | Response |
|---|---|
| Duplicate CDC event | Stable event ID and bounded deduplication |
| Consumer crash | Replay uncommitted offsets |
| Dirty processor crash | Resume processing set; retry handoff |
| Aggregator crash | Replay pending requests; versioned publication |
| Redis data loss | Rebuild from consistent relationship snapshot plus CDC tail |
| Stale writer | Reject retired generation; resolve ambiguous event |
| Cassandra/cache outage | Retry publication; serve last known total if allowed |

A cached total alone is not a replay checkpoint. Recovery requires a consistent snapshot and source positions or durable processing state. Do not replay arbitrary retained Kafka history on top of a total.

## 9. Interview cheat sheet

- Start with one atomic counter, explain hot keys, then shard writes.
- Separate durable user intent from derived counts; CDC solves the source dual-write gap.
- Explain two idempotency layers: relationship changes and event application.
- Distribute high-volume events; consolidate low-volume aggregation notifications.
- Scale shards using measured node load, lag and latency; use hysteresis and cooldown.
- Explain why dirty double buffering and fenced contraction are necessary.
- State the trade-off: eventual freshness and rebuildable state instead of expensive global coordination.

See [Interview Deep Dive](deep-dive.md) for schemas, examples and recovery details.

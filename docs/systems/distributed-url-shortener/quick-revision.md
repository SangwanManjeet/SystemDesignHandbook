---
status: draft
title: Distributed URL Shortener — Quick Revision
tags:
  - url-shortener
  - sharding
  - caching
---

# Distributed URL Shortener — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## 1. Requirements and scale

Create compact links, redirect to the original URL, support custom aliases, expiration and optional click analytics. Assume public immutable destinations, owner-scoped management, and global deduplication only for shared public links with identical settings. Private or campaign links use a separate deduplication scope. Never reuse issued codes.

| Metric | Assumption |
|---|---:|
| Creations/day | 10 million |
| Redirects/day | 1 billion |
| Average creation / redirect QPS | 116 / 11,574 |
| Peak (5x) | 579 / 57,870 |
| Cache hit rate | 95% |
| Peak redirect DB reads | 2,894 before fallback |
| Five-year mappings | 18.25 billion |
| Forward data at 500 bytes/record | 9.125 TB; 27.375 TB with 3 copies |

Storage excludes reverse records, indexes, backups and analytics. Target low redirect latency, durable creation, and high read availability; define revocation freshness explicitly.

## 2. Architecture

```mermaid
flowchart TD
    U[Clients] --> G[GSLB / Route 53]
    G --> L[Regional load balancer]
    L --> R[Rate limiter - Redis]
    R --> C[Creation service]
    R --> D[Redirect service]
    C --> S[PostgreSQL range allocator]
    D --> M[Local LRU and regional Redis]
    M -->|Miss| Q[mongos]
    C --> Q
    Q --> F[MongoDB forward mappings]
    Q --> B[MongoDB reverse mappings]
    D --> K[Kafka click events]
    K --> A[Analytics workers]
    A --> H[ClickHouse]
    F --> I[Change streams / invalidation workers]
    I --> M
```

MongoDB shards are replica sets; each has a writable primary. Regional replicas and caches serve nearby users. `mongos` routes data requests; GSLB routes user traffic. Redis is not authoritative.

## 3. APIs and data model

| API | Behavior |
|---|---|
| POST /api/v1/urls | Create or return existing scoped mapping |
| GET /{code} | 302 with Location header |
| DELETE /api/v1/urls/{code} | Authorized revocation |
| GET /api/v1/urls/{code}/stats | Optional analytics |

| Collection | Key / shard key | Fields |
|---|---|---|
| url_mappings | `_id=shortCode`, hashed shard key | longUrl, scope, owner, expiresAt, status, version |
| url_deduplication | `_id=SHA256(canonical scope + URL + settings)`, range shard key | canonical input, shortCode |
| id_sequences (PostgreSQL) | sequence_name | next_id |

Forward lookup serves redirects; reverse lookup serves creation. A secondary index alone does not provide targeted routing when the query lacks the shard key. MongoDB cannot enforce arbitrary global unique secondary indexes on sharded collections. Equal short codes route to the same shard, where the ordinary unique `_id` index enforces uniqueness; the hashed index itself is not unique.

## 4. Unique ID generation

Allocate disjoint ranges of 10,000 IDs using an atomic PostgreSQL update. Commit durably before returning a range. Each server uses an atomic local counter and prefetches the next range at roughly 80% utilization. Abandon unused ranges after crashes; never reissue them. Failover must preserve acknowledged allocations.

```sql
UPDATE id_sequences SET next_id = next_id + 10000
WHERE sequence_name = 'short_url'
RETURNING next_id - 10000 AS first_id, next_id - 1 AS last_id;
```

Base62 encodes unique integers without collisions if not truncated. Seven fixed-width characters provide 62^7 = 3.52 trillion codes. Use BigInt in JavaScript. Sequential codes are predictable, not authorization tokens. Custom aliases can collide with generated codes: enforce the same unique forward key and retry generated candidates.

## 5. Creation path

```mermaid
sequenceDiagram
    participant C as Creation API
    participant M as MongoDB
    participant S as Local ID range
    C->>M: Lookup scoped URL fingerprint
    alt Existing active mapping
        M-->>C: Existing code
    else Missing mapping
        C->>S: Allocate ID and Base62 encode
        C->>M: Transaction: insert reverse and forward records
        M-->>C: Commit or conflict
    end
```

Normalize conservatively (do not change path case or remove arbitrary query parameters). Verify canonical input on hash matches; reject or explicitly handle a full SHA-256 collision. A check-then-insert alone races: the unique reverse key decides the winner. Use majority-durable transactions and retry transient errors or uncertain commits correctly. Populate caches only after commit. Do not let unrelated users manage a shared public mapping.

Alternative without distributed transactions: reserve reverse key as PENDING, create forward mapping idempotently, then activate reservation. Reconciliation completes abandoned reservations. Never return a pending mapping as complete; use fenced recovery and immutable candidate ownership.

## 6. Redirect and caching

```mermaid
flowchart TD
    A[GET short code] --> B[Local LRU / Redis]
    B -->|Hit| V[Validate status and expiry]
    B -->|Miss| C[Nearest eligible MongoDB replica]
    C -->|Not found| D[Authoritative primary lookup]
    C -->|Found| V
    D -->|Found| V
    D -->|Confirmed absent| E[404]
    D -->|Unavailable| F[503]
    V -->|Active| G[302 Location]
    V -->|Expired or revoked| H[404 or 410]
```

Cache key `url:<code>`; value includes destination, expiry, status and version. TTL is bounded by expiry and revocation policy. Use cache-aside, request coalescing, TTL jitter, short negative caching only after authoritative absence, and local caches for hot keys. CDN caching is optional for public links with acceptable freshness; collect edge analytics if enabled. A stale replica miss is not proof of absence. A stale positive result can also be unsafe after revocation.

## 7. Partitioning and multi-region routing

| Layer | Routing key |
|---|---|
| GSLB | Geography, health |
| Forward MongoDB | Hashed short code |
| Reverse MongoDB | Precomputed scoped URL fingerprint |
| Redis | Short-code cache key |
| Rate limiter | User/API key or IP |
| Kafka click events | Event ID or salted short code |
| Analytics aggregation | Short code after batching |

Replicate each shard to regions where local reads justify storage cost. Otherwise route misses to the owning shard and cache locally. `mongos` maintains chunk placement from config servers. Majority elections can move primaries; if no quorum, strict deduplication writes fail or wait. Existing redirects can remain available subject to revocation guarantees. Relaxing deduplication permits independent regional creation only with disjoint ID ranges and a separately designed regional write store.

## 8. Lifecycle, analytics and failures

- Use 302 by default with explicit cache headers; 301 can persist in browsers and complicate revocation and analytics.
- Expiration is checked at read time. TTL cleanup is asynchronous; coordinate both mapping collections and retain code tombstones where needed.
- Publish invalidations via change streams; prevent stale cache fills with versions or bounded TTL. Strict revocation needs stronger checks than asynchronous invalidation.
- Send click events asynchronously to Kafka; batch or shard counters and store analytics in ClickHouse. Deduplicate by event ID if accuracy requires it. Durable capture costs latency; best-effort capture may lose events.
- On Redis outage, protect MongoDB with admission control. On allocator outage, use remaining ranges. On uncertain transaction commit, resolve outcome rather than blindly issuing a new mapping.

## 9. Interview cheat sheet

| Question | Answer |
|---|---|
| Why two collections? | Different lookup directions need different shard keys |
| Why not just hash the URL to seven characters? | Truncation causes collisions; deterministic probing needs stable occupancy/tombstones |
| Why not check before insert only? | Concurrent requests race; enforce uniqueness atomically |
| Why hashed forward sharding? | Avoid sequential-ID write hotspots |
| Why range allocator? | Amortize global coordination |
| Why not read every region? | Route using shard metadata; cache nearby |
| What consistency matters most? | One short code must never resolve to two unrelated destinations |

Present requirements, scale, forward mapping and redirect first; then add deduplication, ID allocation, sharding, regional routing and failure handling. All sizing and TTL policies are illustrative.

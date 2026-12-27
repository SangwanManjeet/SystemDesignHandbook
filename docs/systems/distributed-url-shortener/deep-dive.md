---
status: draft
title: Distributed URL Shortener — Interview Deep Dive
tags:
  - url-shortener
  - sharding
  - caching
  - multi-region
---

# Distributed URL Shortener — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

## 1. Scope and requirements

Design a service like a public URL shortener. A client submits a destination and receives a compact URL; opening it redirects to the destination. Support custom aliases, optional expiry, revocation and click analytics. Optimize the read-heavy redirect path independently of creation.

Clarify whether identical destinations must share a short code. Two marketing campaigns may need distinct links to the same destination. Our reference design deduplicates shared public links with identical settings globally; private and managed campaign links use a tenant/owner/campaign scope. Custom aliases are independently named resources, not forced into the automatic deduplication policy. Shared links cannot be deleted by arbitrary users who happen to submit the same URL. Assume immutable destinations; an editable-link extension needs versioned invalidation and explicit ownership.

Non-functional requirements: low redirect latency (illustrative regional p99 target 100 ms excluding destination fetch), durable acknowledged creation, high redirect availability, no code reuse, eventual analytics and explicit revocation freshness. A redirect is not a proxy for the destination content. A short code is not a secret or access-control credential.

## 2. Capacity estimation

Assume 10 million creations/day, one billion redirects/day, five-year retention and a peak multiplier of five. Treat creations as distinct mappings for conservative sizing.

| Quantity | Calculation | Result |
|---|---|---:|
| Average create QPS | 10M / 86400 | 116 |
| Average redirect QPS | 1B / 86400 | 11,574 |
| Peak create QPS | average x 5 | 579 |
| Peak redirect QPS | average x 5 | 57,870 |
| Peak DB redirect reads | peak x 5% miss rate | 2,894 |
| Stored mappings | 10M x 365 x 5 | 18.25B |
| Forward storage | mappings x 500 bytes | 9.125 TB |
| Three copies | forward storage x 3 | 27.375 TB |

Use decimal TB. Reverse records, indexes, compression, backups and storage-engine overhead require separate estimates. If 10 million hot cache entries average 500 bytes, raw values alone occupy 5 GB; keys, allocator overhead and replicas increase memory. Measure cache hit rate under the actual popularity distribution. At 200 bytes per click event, one billion events/day produces 200 GB/day before replication and compression. Retention and batching are essential.

Seven Base62 characters provide 3,521,614,606,208 possible fixed-width codes. Capacity is sufficient for the assumptions, but unused allocated IDs, reserved aliases and tombstones consume namespace too. At 10M issued IDs/day, theoretical exhaustion is about 965 years ignoring waste. This is not a forecast of system lifetime.

## 3. Architecture and technology choices

```mermaid
flowchart TD
    U[Clients] --> G[Route 53 / global traffic routing]
    G --> L[Regional ALB]
    L --> T[Redis token bucket]
    T --> C[Creation service cluster]
    T --> R[Redirect service cluster]
    C --> A[Range allocator API]
    A --> P[PostgreSQL durable sequence]
    R --> LC[Local LRU]
    LC -->|Miss| RC[Regional Redis Cluster]
    RC -->|Miss| M[mongos]
    C --> M
    M --> F[MongoDB forward collection]
    M --> B[MongoDB reverse collection]
    CS[Config server replica set] -. Routing metadata .-> M
    F --> X[Change streams / invalidation]
    X --> RC
    X --> LC
    R --> K[Kafka click events]
    K --> W[Analytics consumers]
    W --> SC[Redis sharded counters]
    W --> CH[ClickHouse]
```

| Component | Choice and rationale |
|---|---|
| Global and regional routing | Route 53 and ALB for proximity, health and service scaling |
| Rate limiter | Redis token bucket, atomic Lua per key |
| Mapping database | MongoDB: simple document lookups, sharding and transactions |
| ID allocator | PostgreSQL: durable atomic range reservation |
| Redirect cache | Local LRU and regional Redis Cluster |
| Edge cache | CloudFront, optional for cacheable public redirects |
| Event pipeline | Kafka, asynchronous and replayable |
| Analytics | ClickHouse, time-based analytical queries |
| Monitoring | Prometheus and Grafana |

Read-heavy does not imply NoSQL automatically. PostgreSQL with indexes can handle a smaller deployment. MongoDB is selected here for the key-oriented access patterns and horizontal storage scale. Start with one replica set, then shard when storage or throughput warrants it.

## 4. API design

```http
POST /api/v1/urls
Content-Type: application/json
Idempotency-Key: request-123

{"longUrl":"https://example.com/products/101","expiresAt":null}
```

```json
{"shortCode":"0004c92","shortUrl":"https://sho.rt/0004c92"}
```

Return 201 for new creation, 200 for an existing equivalent mapping, 409 for a conflicting alias or reused idempotency key with different input, 429 for rate limits and 503 for temporary unavailability. An optional `customAlias` requests a specific code. Validate length, allowed alphabet, reserved routes and destination scheme (HTTP/HTTPS). Do not fetch arbitrary destination URLs synchronously; any abuse scanner that fetches URLs must defend against SSRF and private-network access.

```http
GET /0004c92

HTTP/1.1 302 Found
Location: https://example.com/products/101
Cache-Control: no-store
```

`DELETE /api/v1/urls/{code}` requires authorization; `GET /api/v1/urls/{code}/stats` is an optional owner-only analytics API. For non-deduplicated creation, persist an idempotency key scoped to the caller with request fingerprint and result, atomically with creation or via a recoverable reservation. A unique destination fingerprint alone does not cover all API retry semantics.

## 5. Range-based unique ID generation

A central sequence per request is unnecessary. Reserve blocks of IDs and generate locally. PostgreSQL serializes updates to one sequence row.

```sql
CREATE TABLE id_sequences (
    sequence_name TEXT PRIMARY KEY,
    next_id BIGINT NOT NULL CHECK (next_id >= 0)
);
INSERT INTO id_sequences VALUES ('short_url', 1);

UPDATE id_sequences
SET next_id = next_id + 10000
WHERE sequence_name = 'short_url'
  AND next_id + 10000 <= 3521614606208
RETURNING next_id - 10000 AS first_id,
          next_id - 1 AS last_id;
```

Commit before replying. Use a failover configuration that cannot lose acknowledged allocations; asynchronous failover without fencing is unsafe. If the allocator reply is lost, abandoning the reserved block and requesting another is safe. Never reset the sequence from a stale backup while existing links remain valid.

```mermaid
flowchart TD
    G[Global allocator - durable high water mark] -->|1 to 1000000| US[US regional allocator]
    G -->|1000001 to 2000000| EU[Europe allocator]
    G -->|2000001 to 3000000| IN[India allocator]
    US --> A[Server A: 1 to 10000]
    US --> B[Server B: 10001 to 20000]
    A --> C[Atomic local counter]
    A --> D[Prefetched standby range]
```

Hierarchical allocation is optional: regional allocators durably subdivide disjoint global ranges. With 100,000 creations/sec and 10,000 IDs/block, only about ten allocator requests/sec are needed in steady state. At our assumed peak of 579 creations/sec, the average is about 0.058 allocations/sec, excluding startup and waste.

Prefetch at a low-water mark (e.g. 20% remaining). If a server consumes 500 IDs/sec and needs 60 seconds of outage tolerance, reserve at least 30,000 IDs of buffer. Synchronize range switches and local increments across threads. If a server crashes after consuming 8,500 of 10,000 IDs with another 10,000 prefetched, abandon 11,500 IDs. Gaps are harmless. When all ranges are exhausted and allocator unavailable, fail creation safely.

### Base62 implementation

```javascript
function encodeBase62(id) {
    const alphabet = '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ';
    let n = BigInt(id);
    if (n < 0n) throw new Error('negative ID');
    let out = '';
    do {
        out = alphabet[Number(n % 62n)] + out;
        n /= 62n;
    } while (n > 0n);
    if (out.length > 7) throw new Error('namespace exhausted');
    return out.padStart(7, '0');
}
// encodeBase62(1000000n) = '0004c92'
```

Encoding is injective for the supported integers. Do not truncate. Use case-sensitive routing and database collation. Predictable sequential codes can be enumerated; if unpredictability is needed, use a keyed permutation over the code domain or random codes with atomic collision checks. Neither substitutes for authorization.

## 6. Data model and sharding

### Forward mapping

```json
{
  "_id": "0004c92",
  "longUrl": "https://example.com/products/101",
  "scope": "public-shared",
  "ownerId": null,
  "dedupKey": "sha256-hex",
  "status": "ACTIVE",
  "version": 1,
  "createdAt": "2026-01-01T00:00:00Z",
  "expiresAt": null
}
```

### Reverse mapping

```json
{
  "_id": "sha256-hex",
  "canonicalInput": "canonical serialized scope, URL and settings",
  "shortCode": "0004c92",
  "createdAt": "2026-01-01T00:00:00Z"
}
```

Use unambiguous canonical serialization of scope, URL and settings. Normalize scheme and hostname conservatively; preserve path case, meaningful query parameters and fragments. Avoid treating all syntactically similar URLs as equivalent. SHA-256 is a compact lookup fingerprint, not a mathematical guarantee of equality. Compare the canonical input on a match. Our simple policy rejects a genuine full-hash collision rather than returning a wrong mapping; an extension can use collision buckets or a secondary discriminator.

```javascript
sh.shardCollection('shortener.url_mappings', { _id: 'hashed' });
sh.shardCollection('shortener.url_deduplication', { _id: 1 });
```

The forward collection hashes the short code, distributing sequential IDs. The reverse collection uses a range shard key on the already uniform SHA-256 fingerprint; pre-split and distribute ranges as needed for initial load. The ordinary `_id` index is unique; the hashed index is not. Equal forward IDs route to the same shard. Reverse `_id` is itself the shard key, allowing uniqueness enforcement. Use simple binary collation for identifiers.

### Why two collections?

| Access pattern | Forward shard by code | Reverse shard by fingerprint |
|---|---|---|
| Resolve code | Targeted | Scatter-gather |
| Find equivalent destination | Scatter-gather | Targeted |
| Enforce destination uniqueness | Not via arbitrary secondary unique index | Unique shard key |

A local secondary index helps a shard find a row but does not tell `mongos` which shard owns it. In an unsharded collection a unique fingerprint index is sufficient; in a sharded collection arbitrary global unique secondary indexes are not supported. Separate lookup structures make both access paths targeted at the cost of maintaining two records.

MongoDB config servers store collection and chunk placement metadata. `mongos` caches that metadata, routes queries, refreshes stale routing information and coordinates distributed operations. Each shard is a replica set with its own primary. Adding shards redistributes chunks; it does not change short codes. Monitor chunk distribution and migration load. A hot individual key still needs caching even with many shards.

## 7. Creation, concurrency and custom aliases

```mermaid
sequenceDiagram
    participant A as Creation server A
    participant B as Creation server B
    participant M as MongoDB shards
    A->>M: Lookup fingerprint H
    B->>M: Lookup fingerprint H
    M-->>A: Missing
    M-->>B: Missing
    A->>M: Transaction insert H and code A
    B->>M: Transaction insert H and code B
    M-->>A: Commit
    M-->>B: Conflict / retry
    B->>M: Read winning mapping
    M-->>B: Code A
```

A primary does not make a multi-request check-then-act sequence atomic. The unique reverse key resolves concurrent creations. Allocate candidate ID, insert reverse and forward documents in one transaction, then cache and respond after successful commit. Use snapshot transaction reads where needed and majority write concern. Retry transient transaction errors; retry or resolve uncertain commit outcomes using the driver transaction protocol. A duplicate key may mean either a destination conflict or a custom alias collision: inspect the relevant key, verify the winning record and retry appropriately. Never return a mapping whose canonical input differs.

For custom aliases, both regional requests route to the same forward shard. An atomic insert wins; the loser gets 409 unless it is an authenticated idempotent retry. Generated and custom codes can share a namespace, but generated candidates must retry if occupied. Alternatively reserve a separate custom path. Reject reserved API routes. Keep issued-code tombstones if records are physically removed so old links cannot be reassigned.

Global deduplication of public links is separate from ownership. A shared link may have no individual owner; managed links use owner scope. Expired or revoked mappings must not be returned as active. Replace or remove their reverse entries in a transaction with lifecycle changes, without reusing the old forward code.

## 8. Alternative: deterministic hash generation

A hash-based generator removes the central allocator. Compute SHA-256 of the canonical input and a probe number, reduce to the seven-character namespace and attempt an atomic insert. On conflict, return the existing code only if canonical input matches; otherwise try another probe.

```javascript
// sha256BigInt returns a nonnegative integer from a SHA-256 digest.
function candidate(canonicalInput, attempt) {
    const h = sha256BigInt(JSON.stringify([canonicalInput, attempt]));
    return encodeBase62(h % (62n ** 7n));
}
```

Modulo reduction has negligible bias for a 256-bit uniform digest and this namespace. Taking a variable-width Base62 prefix is not necessarily uniform. For M possible codes and N distinct inputs, probability of at least one collision is approximately `1 - exp(-N*(N-1)/(2*M))`. With seven characters the 50% point is about 2.21 million inputs. This is not a 50% collision rate per insertion; the next insertion collision probability is approximately occupied slots divided by M.

Deterministic probing can avoid a reverse index only with stable normalization, probing rules and occupancy semantics. Example: URL C occupies probe 2 because probes 0 and 1 were occupied. If probe 0 is later deleted, resubmitting C might create a duplicate there. Tombstones or a reverse lookup are needed. Expiry, custom aliases and policy changes complicate this design. Keep the range allocator plus reverse mapping as our reference because its uniqueness model is easier to defend.

## 9. Alternative: reservation state machine without distributed transactions

```mermaid
stateDiagram-v2
    [*] --> PENDING: Unique reverse reservation
    PENDING --> PENDING: Idempotent recovery
    PENDING --> ACTIVE: Forward mapping verified
    ACTIVE --> REVOKED: Lifecycle change
```

Reserve the fingerprint first with a stable reservation ID, candidate code and version. Create the forward record with that reservation ID; retries verify identity rather than overwrite. Conditionally activate the reverse reservation after verifying the forward record. Return success only after activation. A pending request can be resumed or receive a retryable response.

A reconciliation service scans `(status, updatedAt)` indexes or consumes change streams. A crash after reservation leaves a recoverable PENDING record. A crash after forward insert leaves an idempotently finalizable reservation. A lost response after activation returns the existing mapping. Do not expire reservations blindly while stale workers may still act.

For a simple safe variant, reserve generated-only codes in a separate namespace, keep each reservation's candidate immutable and complete it rather than reassign it. If shared aliases can occupy a candidate, changing the candidate requires a fenced protocol preventing stale forward writes; a version check only on the reverse document is insufficient. Pending forward records may become visible before finalization unless the redirect path validates activation; this is a trade-off versus atomic transactions. Use transactions in the reference design and introduce reservations only after measuring a bottleneck.

## 10. Redirect path and cache design

```mermaid
flowchart TD
    U[GET code] --> L[Local LRU]
    L -->|Miss| R[Regional Redis]
    R -->|Miss| M[Nearest eligible MongoDB replica]
    M -->|Missing or unavailable| P[Authoritative shard primary]
    P -->|Confirmed absent| N[404]
    P -->|Unavailable| E[503]
    L -->|Hit| V[Validate status and expiry]
    R -->|Hit| V
    M -->|Found| V
    P -->|Found| V
    V -->|Active| D[302 redirect]
    V -->|Expired or revoked| X[404 or 410]
```

Use cache-aside: look up the code, retrieve the authoritative mapping on a miss, populate caches and return the redirect. A Redis key `url:0004c92` stores destination, status, version and expiration. A local LRU may retain hot entries for seconds; Redis can retain immutable mappings longer, subject to revocation requirements. Set TTL to the minimum of configured freshness and remaining lifetime. Check expiry explicitly on every hit. Use request coalescing for concurrent misses and jitter for mass expiry.

At 95% hit rate, 100,000 redirects/sec produces 5,000 DB reads/sec before retries and regional fallback. A viral code can still overload one Redis primary. Local caches, eligible Redis read replicas, or multiple identical cache keys spread reads; unlike sharded counters, these copies are not summed. CDN caching is useful for public immutable redirects if policy permits. Default 302 with `Cache-Control: no-store` preserves control and analytics; explicitly cache at the edge only for eligible links. 301 is permanent and may persist in browsers, making revocation harder. Status codes alone do not determine caching.

Negative caching protects against random invalid codes, but only cache confirmed absence briefly and invalidate on creation. Bound the number of negative entries to prevent memory exhaustion. Bloom filters can reduce nonexistent-key lookups, but a stale filter must not reject a newly created valid code. Use rate limiting and overload protection even when caches are unavailable.

## 11. Multi-region data placement and routing

```mermaid
flowchart TD
    G[GSLB] --> US[US API and Redis]
    G --> EU[Europe API and Redis]
    G --> IN[India API and Redis]
    US --> M[Regional mongos routers]
    EU --> M
    IN --> M
    M --> A[Shard A - US primary]
    M --> B[Shard B - Europe primary]
    M --> C[Shard C - India primary]
    A -. Replication .-> AR[Europe and India secondaries]
    B -. Replication .-> BR[US and India secondaries]
    C -. Replication .-> CR[US and Europe secondaries]
```

GSLB selects a nearby healthy API region, not the database shard. `mongos` computes the shard-key routing using cluster metadata and chooses an eligible replica according to read preference. Full regional replica placement means each region eventually holds all mappings, with higher storage and replication cost. Partial placement saves storage but incurs cross-region cache misses. The same shard may move primary location without changing its logical identity.

Example: India receives `GET /0004c92`. Regional Redis misses; mongos identifies shard A. If a local eligible secondary has the record, serve it. If absent or unavailable, query the authoritative primary. If the primary confirms absence, return 404; if unavailable, return 503 rather than falsely asserting absence. Choose suitable read/write concerns; a primary read is not by itself a universal linearizability guarantee. For strict single-document authoritative reads use the appropriate supported consistency semantics. A transaction's effects across shards can become visible at different times to weak outside reads, so use appropriate read concerns when observing related records.

A newly created URL may not have replicated yet. Majority-acknowledged creation plus primary fallback avoids most false misses. Stale positive reads after deletion are a different problem: fallback on misses cannot detect them. Use bounded cache and replica staleness, versioned invalidation, and stronger authoritative checks for security-sensitive revocation.

Alternative: maintain a partition-to-home-region directory, e.g. hash(code) to logical partition 17 to US, then fetch remotely and cache locally. MongoDB already provides database routing in our reference architecture. Encoding region bits into IDs enables independent regional namespaces but couples ID format to initial placement; migration still needs routing metadata and larger IDs can lengthen codes.

### Region failures and consistency

A three-member shard replica set with one member per region can elect a new primary when two eligible connected voters survive. This is conditional on quorum, election and safe durability configuration; cross-region majority writes add latency. If India is isolated with only one voter, it cannot accept authoritative writes. Strict global deduplication creation returns 503 or waits. Existing redirects may continue from eligible caches and replicas subject to revocation policy.

If the business relaxes global deduplication, independent regional stores can issue distinct codes using disjoint ID ranges and later reconcile canonical reverse mappings. Keep already shared codes valid. This is an alternative architecture, not permission to write to an isolated secondary. Global alias uniqueness still needs coordination or a separate namespace. Prioritize redirect availability over optional deduplication, but never allow one code to resolve to unrelated destinations.

## 12. Expiration, deletion and cache invalidation

Use a logical status transition and version increment. In one transaction revoke the forward record and remove or update its matching reverse record. A new creation can receive a new code; old codes remain reserved. Use MongoDB change streams to publish invalidation events with code and version to regional consumers. Invalidate Redis, local caches and any eligible CDN entries. Persist resume tokens and reconcile after gaps. Guard against a stale read repopulating a cache after invalidation using version floors or tombstones; otherwise bound the exposure by TTL. Do not claim instantaneous global revocation with asynchronous invalidation.

MongoDB TTL indexes delete asynchronously. Do not independently TTL-delete forward records while reverse records remain active. Use a coordinated cleanup job, retaining a minimal permanent code reservation if the full record is removed. An index on expiry supports cleanup. If an expired reverse record is encountered during creation, atomically replace its association only after checking current status and expiry. Security takedowns may require fail-closed checks or short authoritative freshness windows. Define this SLA with the interviewer.

## 13. Analytics without a write hotspot

Do not increment a MongoDB clickCount on every redirect. Emit click events to Kafka and aggregate asynchronously. A sample event:

```json
{"eventId":"E101","shortCode":"0004c92","timestamp":"2026-01-01T00:00:00Z","country":"IN","deviceType":"mobile"}
```

Partition by event ID or salted code, not code alone for viral links. Consumers batch updates or use Redis sharded counters and periodically aggregate; ClickHouse stores event/time-bucket analytics. Deduplicate events by stable event ID when required; Kafka delivery alone does not guarantee exactly-once external updates. Best-effort asynchronous capture can lose events on process crash. If every click must be durable, use a durable event collector or log and accept the latency/cost trade-off. Collect CDN logs for edge-served redirects. Minimize personal data and set retention limits.

## 14. Partitioning summary

| Layer | Key / strategy | Why |
|---|---|---|
| GSLB | Region and health | User proximity |
| API services | Load balancing | Stateless compute |
| Allocator | Non-overlapping numeric ranges | Local generation |
| Forward MongoDB | Hashed short code | Targeted redirect, uniform placement |
| Reverse MongoDB | Scoped SHA-256 fingerprint | Targeted deduplication and uniqueness |
| Redis | Cache key hash slot | Distribute cache entries |
| Rate limiter | User/API key or IP | Per-client enforcement |
| Kafka | Event ID or salted code | Avoid viral event hotspot |
| Analytics | Code after batching | Per-link totals |

Redis Cluster maps keys to 16,384 slots; a cluster-aware client handles slot ownership and redirections. One key is not split across nodes. Rate-limit Lua scripts are atomic within Redis, not across MongoDB or Kafka. A regional limiter is not automatically a strict global quota; allocate regional budgets or coordinate globally if needed. Each partitioning strategy is independent and follows its access pattern.

## 15. Failure handling and operational metrics

| Failure | Response |
|---|---|
| Creation server crash | Abandon unused ranges; retry creation idempotently |
| Allocator unavailable | Use buffered IDs, then reject safely |
| Allocator failover | Preserve committed high-water mark; fence old primary |
| Concurrent duplicate creation | Unique reverse key and transaction retry |
| Alias collision | Unique forward key; retry generated code or return 409 |
| Unknown transaction outcome | Resolve commit before creating a replacement |
| Redis unavailable | Bounded DB fallback, circuit breaker and admission control |
| Regional replica lag | Primary fallback on miss; freshness controls on hits |
| Region failure | GSLB failover; replica election if quorum survives |
| Invalidation consumer lag | Replay and reconcile; enforce bounded freshness |
| Analytics backlog | Kafka buffering, scale consumers, alert on lag |

Monitor redirect p50/p95/p99 latency by region, error and false-miss rates, cache hit rate, hot keys, eviction, database CPU/IOPS, chunk skew, replication lag, transaction conflicts and commit latency, allocator remaining ranges and allocation latency, Kafka consumer lag, invalidation age and revocation SLA violations. Alert on exhausted namespace headroom and abnormal alias conflicts. Load-test cache cold starts, regional failover and viral links. Back up mapping data and allocator state with a recovery procedure that never reissues codes.

## 16. Interview follow-ups and trade-offs

| Question | Answer |
|---|---|
| Why MongoDB? | Key lookups, horizontal storage scale and replica sets; SQL is also viable |
| Why not a unique long URL index on the forward collection? | Sharded uniqueness restrictions and scatter-gather routing |
| Why two collections? | Independent targeted access paths |
| Why not UUID directly? | Base62 of 128 bits is longer; bounded sequence is compact |
| Why not random seven-character codes? | Valid with atomic collision retry; simpler allocator, probabilistic collisions |
| Can hash generation remove the reverse index? | Only with stable probing and occupancy semantics; deletion complicates it |
| Can custom aliases collide? | Yes; same forward uniqueness constraint |
| Does primary-secondary replication prevent duplicates? | No; atomic uniqueness constraints do |
| Can we avoid distributed transactions? | Reservation and reconciliation, with explicit intermediate states and fencing |
| Why not full regional replication always? | Storage, bandwidth and majority-write latency |
| Can a cache miss return 404 immediately? | No, a lagging replica may not yet contain the mapping |
| Why 302? | Easier control of caching, analytics and revocation |
| How do we handle hot keys? | Local/edge caches, read copies and request coalescing |

## 17. Suggested 45-minute interview walkthrough

| Minutes | Focus |
|---|---|
| 0–5 | Requirements, deduplication scope, expiry, consistency |
| 5–10 | Capacity, APIs, simple forward mapping and redirect |
| 10–18 | Base62, range allocator, prefetch and failures |
| 18–26 | MongoDB shard keys, reverse mapping, concurrent creation |
| 26–34 | Cache hierarchy, hot keys, multi-region data routing |
| 34–40 | Failover, revocation, analytics |
| 40–45 | Trade-offs, alternatives and bottlenecks |

The key mental model: the allocator guarantees numeric ID uniqueness; Base62 preserves it; database constraints enforce code and business-level uniqueness; mongos routes data; GSLB routes users; Redis accelerates reads; Kafka decouples analytics. Start simple and introduce each component to solve an observed or estimated bottleneck.

## References for further study

- [MongoDB shard keys](https://www.mongodb.com/docs/manual/core/sharding-shard-key/)
- [MongoDB unique indexes](https://www.mongodb.com/docs/manual/core/index-unique/)
- [MongoDB transactions](https://www.mongodb.com/docs/manual/core/transactions/)
- [MongoDB read preference](https://www.mongodb.com/docs/manual/core/read-preference/)
- [Redis Cluster specification](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)
- [PostgreSQL UPDATE](https://www.postgresql.org/docs/current/sql-update.html)

Design assumptions, thresholds and placement are illustrative. This is a proposed interview architecture, not a claim about a proprietary URL shortener implementation. SQL, MongoDB commands and diagrams are illustrative and require integration testing before production use.

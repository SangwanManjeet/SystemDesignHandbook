---
status: draft
title: Twitter-like System — Interview Deep Dive
tags:
  - social-network
  - timeline
  - recommendation
---

# Twitter-like System — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

This is an independent reference design at Twitter-like scale, not a claim about its proprietary architecture. All capacity and latency numbers are assumptions to validate with benchmarks.

## 1. Requirements and capacity

Support posting and deleting text/media tweets, likes, reposts, follows, search, profile timelines, chronological Following feeds and personalized For You feeds. Exclude messaging and ads. Aim for durable writes, high availability, ordinary timeline reads around 200 ms, read-your-own-write for authors, eventual counts and fan-out, explicit deletion and privacy SLAs.

| Metric | Assumption | Derived load |
|---|---:|---:|
| Registered users | 1B | 200B follows at 200/user |
| DAU | 250M | 5B timeline requests/day at 20/user |
| Posts | 500M/day | 5,787/s average, 28,935/s peak |
| Likes | 5B/day | 57,870/s average, 289,350/s peak |
| Timeline reads | 5B/day | 57,870/s average, 289,350/s peak |
| Tweet bytes | 1 KB | 500 GB/day, 912.5 TB/5 years |

Peak multiplier 5; three copies of tweet data require 2.74 PB before indexes, backups, media and projections. Naive fan-out to 200 recipients per post implies 100B timeline writes/day or 1.16M/s average. Actual distribution is skewed: a single celebrity post can dominate workload.

## 2. Architecture and technology choices

```mermaid
flowchart TD
 C[Clients] --> G[Route 53 / Envoy / rate limiter]
 G --> U[User service]
 G --> T[Tweet service]
 G --> S[Social graph service]
 G --> H[Timeline service]
 G --> E[Engagement service]
 G --> Q[Search service]
 U --> SQL[(MySQL + Vitess)]
 T --> DB[(Cassandra tweets)]
 S --> GR[(Cassandra graph)]
 E --> ER[(Sharded MySQL relationships)]
 DB --> K[Kafka / reliable CDC]
 GR --> K
 ER --> K
 K --> W[Fan-out coordinator and workers]
 W --> HT[(Cassandra home timeline)]
 W --> RC[(Redis timeline cache)]
 H --> HT
 H --> RC
 H --> OC[(Redis object cache)]
 K --> IX[Indexer]
 IX --> ES[(Elasticsearch)]
 Q --> ES
 K --> FL[Flink]
 FL --> FS[(Online features)]
 FL --> DL[(S3 / Parquet)]
 DL --> TR[Spark / PyTorch training]
 TR --> MR[Model registry]
 H --> ML[Ranking service / Triton]
 ML --> FS
 ML --> ES
 MR --> ML
 C --> CDN[CloudFront]
 CDN --> S3[(Private S3 media)]
```

Use separate service-owned stores. Cassandra suits predictable high-volume key-based access; MySQL/Vitess suits transactional user metadata and relationship/outbox operations; Elasticsearch colocates inverted indexes with ranking. Redis is a serving optimization, not the authoritative tweet store. Kafka decouples projections from writes. Prometheus/Grafana monitor lag, throughput, latency and errors; ClickHouse can serve analytics.

## 3. APIs and IDs

| Method | Endpoint | Semantics |
|---|---|---|
| POST | /v1/tweets | Create with idempotency key |
| GET/DELETE | /v1/tweets/:id | Retrieve/delete |
| PUT/DELETE | /v1/tweets/:id/like | Set desired reaction state |
| PUT/DELETE | /v1/tweets/:id/repost | Set repost state |
| PUT/DELETE | /v1/users/:id/follow | Set follow state |
| GET | /v1/users/:id/tweets | Profile timeline |
| GET | /v1/timeline/following | Chronological feed |
| GET | /v1/timeline/for-you | Ranked feed |
| GET | /v1/search?q=redis | Search |

All list APIs use opaque signed cursors bound to requester and query. Authentication supplies identity; never trust a caller-provided author ID. Rate limit by user/API key/IP as appropriate.

Snowflake-style 64-bit IDs: 1 unused bit, 41 timestamp bits (~69 years), 10 worker bits, 12 sequence bits (4096 IDs/ms/worker). Allocate worker identities with exclusive ownership and safe restart fencing; wait or fail on clock rollback or sequence exhaustion. IDs are approximately chronological, not strict global order. Use strings/BigInt in JavaScript to preserve precision. Persist idempotency-key-to-tweet-ID mapping before retries can allocate another ID; a durable reservation with recovery is one option.

## 4. Data models

### User metadata (MySQL/Vitess)

```sql
CREATE TABLE users (
 user_id BIGINT PRIMARY KEY,
 username VARCHAR(100), display_name VARCHAR(255),
 bio TEXT, avatar_path VARCHAR(1024),
 account_type VARCHAR(20), status VARCHAR(20),
 policy_version BIGINT, created_at TIMESTAMP
);
```

Shard by user ID. A globally unique username mapping requires a separate authoritative lookup or suitable unique routing mechanism. Do not assume a local unique index is globally unique across shards.

### Tweets (Cassandra CQL)

```sql
CREATE TABLE tweets_by_id (
 tweet_id bigint PRIMARY KEY,
 author_id bigint, content text, media_ids list<text>,
 tweet_type text, original_tweet_id bigint,
 created_at timestamp, status text, version bigint
);
CREATE TABLE tweets_by_user (
 user_id bigint, time_bucket text, tweet_id bigint,
 created_at timestamp, tweet_type text,
 PRIMARY KEY ((user_id,time_bucket),tweet_id)
) WITH CLUSTERING ORDER BY (tweet_id DESC);
```

The first table supports point reads, lifecycle and ownership. The second supports ordered profile reads. Monthly buckets bound partition size; unusually prolific accounts may need smaller buckets. Keep an index of nonempty buckets to avoid scanning years of empty history. Media bytes live in S3, not Cassandra.

### Social graph (Cassandra)

```sql
CREATE TABLE following_by_user (
 user_id bigint, followed_user_id bigint,
 followed_at timestamp, status text, version bigint,
 PRIMARY KEY ((user_id),followed_user_id)
);
CREATE TABLE followers_by_user (
 followed_user_id bigint, bucket_id int, follower_id bigint,
 followed_at timestamp, status text, version bigint,
 PRIMARY KEY ((followed_user_id,bucket_id),follower_id)
);
```

Authoritative following table supports membership and listing. Reverse projection supports fan-out and notifications. For 100M followers, 1024 hash buckets average ~97,656 rows each. Cassandra hashes the composite partition key and assigns replicas; application buckets are not physical nodes. Choose bucket count from measured partition bytes and writes. Store versioned configuration; changing modulo without migration loses lookups. Fixed virtual buckets simplify routing. Page one bucket at a time for unordered lists; chronological lists need a separate ordering projection and merge.

Use conditional state transitions (LWT where needed) and durable CDC. Retain inactive relationship versions long enough to reject stale events. Cassandra CDC needs a reliable publisher, checkpoints, deduplication and reconciliation; it is not an automatic exactly-once Kafka pipeline.

### Home timeline (Cassandra)

```sql
CREATE TABLE home_timeline_by_user (
 recipient_id bigint, time_bucket text,
 created_at timestamp, entry_id bigint,
 tweet_id bigint, actor_id bigint,
 PRIMARY KEY ((recipient_id,time_bucket),created_at,entry_id)
) WITH CLUSTERING ORDER BY (created_at DESC,entry_id DESC);
```

Entry ID is stable across retries and distinguishes repost activity from original content. Store references only. Use bounded retention and TTL for materialized entries; old pages can be reconstructed under a documented history policy. TTL expiration and compaction are asynchronous.

## 5. Posting and read-your-own-write

```mermaid
sequenceDiagram
 participant C as Client
 participant T as Tweet service
 participant D as tweets_by_id
 participant A as tweets_by_user
 participant K as CDC / Kafka
 participant W as Fan-out workers
 C->>T: POST with idempotency key
 T->>D: Durable idempotent write
 T->>A: Durable author index write
 T-->>C: Success + tweet ID / session token
 D-->>K: Durable change event
 K-->>W: Fan-out jobs
 C->>T: Profile read with session token
 T->>A: Fresh read, bypass stale cache
 T-->>C: Includes acknowledged tweet
```

Write the author index synchronously: acknowledge only after both tweet and author index writes succeed. These are different Cassandra partitions: synchronous does not mean atomic. A crash between writes can leave an orphan tweet. Use durable idempotency reservations, retry both writes with the same ID, and a reconciliation worker. A logged batch can aid eventual completion but does not provide cross-partition isolation. If fan-out must not begin before publication completes, use a durable PENDING to ACTIVE transition after the author index write; consumers process ACTIVE events only and readers filter PENDING entries.

RF=3 with LOCAL_QUORUM reads and writes in the same DC gives overlapping replica sets under normal conditions. This is not a global linearizability guarantee. Route the author's session to its write region or use a stronger cross-region protocol. Cache invalidation alone has races: carry a session token with acknowledged tweet IDs/version, bypass stale cache and merge verified recent writes when needed. A Redis recent-writes buffer can accelerate this but is not durable. The UI can optimistically display the POST response, but that alone does not guarantee subsequent API reads.

Media: client obtains scoped presigned multipart upload URLs, uploads directly to private S3, finalizes upload, and processing workers generate thumbnails/encoded media. Tweet creation validates ownership and readiness of referenced media. CDN serves authorized media; app servers do not proxy large bytes.

## 6. Timeline strategies

Profile timeline is simply an ordered query of tweets_by_user followed by hydration. No ML required. Following timeline combines accounts the viewer follows. For You combines followed and recommended candidates and ranks them.

### Pull / fan-out on read

Fetch recent author timelines in parallel, merge with a max heap. Example U1 follows A:[105,101], B:[108,102], C:[107,103]. Heap starts with 105,108,107. Pop 108, insert 102; pop 107, insert 103; pop 105, insert 101. Output 108,107,105,103,102,101. Complexity O(F + K log F) for F sources and K results, assuming heapify and available source heads. Network fan-out dominates for hundreds of accounts. Batch and cache author lists.

### Push / fan-out on write

On publish, fetch follower buckets and insert references into recipients' server-side materialized feeds. This is not WebSocket delivery. Reads are fast but write amplification is large. 100M recipients at 100K inserts/sec takes ~1000 seconds even with dedicated capacity.

### Hybrid

```mermaid
flowchart TD
 A[Ordinary author publishes] --> K[Kafka]
 K --> W[Fan-out workers]
 W --> H[(Materialized feeds)]
 B[Celebrity publishes] --> P[(Author timeline)]
 U[Viewer request] --> H
 U --> P
 H --> M[Merge sorted candidates]
 P --> M
 M --> F[Dedup / following / authorization]
 F --> Y[Batch hydrate]
 Y --> R[Response]
```

Push ordinary authors to recently active recipients, pull celebrity authors. Classify by posting frequency times eligible audience, not follower count alone. Compare push writes/day against expected read-time retrieval cost and freshness targets. A 100K-follower account posting 100 times/day causes more writes than a 1M-follower account posting once/day. Store mode and configuration version. During transition, overlap push/pull and backfill before removing old mode; deduplicate by entry ID. Celebrity read hotspots are mitigated by local caches, shared regional author lists, replicas and coalescing.

Inactive users: skip eager fan-out after an activity threshold. On return, fetch current following list, retrieve recent author posts, merge and materialize a fresh bounded feed. Reconstructing current chronological feed is possible; exact historical feed exposure is not, without impression logs, historical graph and ranking snapshots.

## 7. Fan-out worker internals

```mermaid
flowchart TD
 E[Tweet ACTIVE event] --> C[Coordinator]
 C --> J[Durable bucket jobs]
 J --> W1[Worker 1]
 J --> W2[Worker 2]
 J --> W3[Worker 3]
 W1 --> G[(Follower buckets)]
 W2 --> G
 W3 --> G
 W1 --> H[(Recipient timeline partitions)]
 W2 --> H
 W3 --> H
 H --> R[(Redis cache projection)]
```

Job identity: tweet ID + follower bucket + configuration version. Include cursor/checkpoint and author ID. Coordinator must reliably create all jobs, using durable job records or idempotent replay. Workers read bounded pages, filter eligible recipients, write stable timeline keys, checkpoint after durable writes, then acknowledge. Use bounded concurrency, backpressure, retries and DLQ. Kafka partitions distribute jobs; long jobs should be split into bounded units or use a durable scheduler to avoid consumer poll timeouts. Duplicate delivery is expected.

Multiple workers can update one Redis sorted set safely: individual ZADD is atomic and stable members deduplicate. Use Lua to combine insertion and trimming atomically within one slot. Out-of-order delivery is sorted by publication time, not arrival. A user following many prolific authors can become a hot key; cap feed size, batch writes, coalesce updates or move that recipient toward pull. Cache update failures do not invalidate durable Cassandra writes; repair or invalidate cache and reload.

## 8. Redis serving layer

| Key | Structure | Purpose |
|---|---|---|
| tweet:T101 | String/hash | Shared tweet object |
| user:U101 | Hash | Public profile |
| home:U101 | Sorted set | Recent following entries |
| profile:U101 | Sorted set | Recent author entries |
| following:U101 | Set | Cached following list |
| followers:U101:17 | Set | Optional hot follower bucket |
| stats:T101 | Hash | Aggregated counts |
| counter:T101:17 | Hash | Partial counters |
| liked:U101:T101 | String | Selectively cached viewer reaction |
| blocked:U101 | Set | Cached block list |
| policy:T101 | Hash | Cached lifecycle/policy, not strict authority |
| features:user:U101 | Hash | Online user features |
| features:tweet:T101 | Hash | Tweet features |
| features:affinity:U101:U202 | Hash | Sparse pair features |
| feed:U101:S123 | List | Ranked session |
| trending:IN | Sorted set | Shared trending candidates |
| rate:U101:post | Hash | Token bucket state |

Separate clusters by workload: timeline, objects, graph, counters, features, rate limiting and ranked sessions. This isolates eviction, memory and CPU pressure. Use cache-aside, TTL jitter, negative caching with bounded freshness, local LRU and request coalescing. Redis Cluster hashes keys into slots; multi-key commands require colocation or client-side fan-out. Use hash tags only when atomic colocated operations are required.

```redis
ZADD home:U101 1796112000000 00000000000000000901
ZREVRANGE home:U101 0 19
```

Scores are millisecond timestamps; fixed-width IDs break ties lexicographically. Arbitrary 64-bit IDs cannot be exactly represented as double scores. Cursor logic must handle equal timestamps, not merely use an exclusive timestamp boundary. Bound sorted sets to e.g. 500 entries. At 50M cached users, 500 entries and 80 bytes/entry, primary memory is 2 TB; one replica doubles it, before fragmentation and overhead. Benchmark actual encoding. Redis is rebuildable; durable materialized timelines live in Cassandra.

## 9. Hydration and pagination

```mermaid
flowchart TD
 C[Candidate IDs] --> A[Batch lifecycle and authorization]
 A --> T[Tweet objects]
 A --> U[Author profiles]
 A --> S[Aggregated stats]
 A --> E[Viewer reaction state]
 T --> M[Compose response]
 U --> M
 S --> M
 E --> M
```

Deduplicate IDs and batch-fetch via service APIs. Each service groups cache misses by database shard. Avoid N+1 calls. Reposts require both actor and original tweet/author policy checks. Only return authorized content; do not expose stale snippets or metadata. For strict guarantees revalidate at the serving boundary according to the revocation contract.

Chronological cursor includes viewer, feed type, high watermark and last consumed (timestamp, entry ID). Suppose push candidates [110,108,106] and pull [109,107,105]; first page of three is [110,109,108]. Next page queries both sources below 108, retaining 107 and 106. Do not advance each source to its last fetched item. If filtering or deduplication consumes candidates, track the last examined key without skipping eligible unreturned entries. Late arrivals older than the cursor can appear on later pages; a high watermark alone is not a full snapshot. For strict snapshot pagination materialize a session. Sign cursors and bind them to the viewer.

## 10. Follow and unfollow races

Follow updates authoritative relationship, emits event and optionally backfills recent posts. Pull accounts need no backfill. Reverse graph may lag; reconcile missing deliveries using author timelines or a recent-post backfill. On unfollow, filter cached entries against current following membership, then clean up lazily. Example: follow at 10:00, post at 10:01, unfollow at 10:02, delayed fan-out at 10:03. The stale insertion is harmless only if the read path checks sufficiently fresh membership. For You may still recommend unfollowed public authors unless muted/blocked. Protected accounts require approved follow state.

## 11. Likes and reposts

Use sharded MySQL with deterministic routing by hash(tweet_id,user_id), unique pair and transactional outbox on the same shard. Store active state and monotonic version. Conditional transition from inactive to active emits +1; duplicate subscribe/like emits no delta; active to inactive emits -1. Retain versions for retries and ordering. Kafka partitions by relationship pair, not tweet alone, to avoid viral hotspots.

```sql
CREATE TABLE tweet_likes (
 tweet_id BIGINT, user_id BIGINT,
 active BOOLEAN, version BIGINT, updated_at TIMESTAMP,
 PRIMARY KEY(tweet_id,user_id)
);
```

Counter consumers deduplicate stable event IDs, route retries to the same counter shard, atomically apply delta and mark dirty (Redis Lua with colocated keys). Aggregators process dirty counters, publish versioned totals to durable storage and cache. Use double-buffered dirty sets or equivalent to avoid losing updates during aggregation; recover unfinished batches. Reconcile from authoritative relationships and CDC replay after loss. Dynamic shard changes need generation-aware routing and fenced retirement. Do not increment main tweet row on every like.

Repost is a relationship plus a timeline activity. Store unique (original_tweet_id,reposting_user_id) with stable repost entry ID and version. Outbox drives idempotent activity projection and counter. Undo marks activity inactive. Original content is not copied. If five followed accounts repost the same tweet, group by original ID and preserve a bounded list of reposting actors; choose newest eligible activity for chronological placement. Session deduplication avoids repeat appearances across pages. Deleting original hides all reposts via original lifecycle check.

## 12. Search

Elasticsearch indexes tweet ID, author, text, hashtags, language, creation time, lifecycle version and eligibility hints. Document sharding by tweet ID within time-based indexes distributes storage. Kafka consumers bulk index changes and reject stale versions. Each search shard uses Lucene inverted indexes and BM25, optionally combining recency, engagement and semantic relevance. Coordinator merges local top-K results; global term statistics or suitable ranking calibration may be needed for comparable scores. Use point-in-time plus search_after for stable pagination. Batch-authorize candidates before returning snippets; overfetch to compensate for filtered results. Do not update the index on every like: use periodic aggregate features. Search is eventually consistent and not the security boundary.

## 13. For You recommendations: runtime vs offline

```mermaid
flowchart TD
 E[Impressions / clicks / likes / reposts] --> K[Kafka]
 K --> F[Flink feature jobs]
 F --> O[(Redis online features)]
 F --> D[(S3 Parquet offline data)]
 D --> T[Spark / PyTorch training]
 T --> M[Versioned model registry]
 U[User opens For You] --> C[Candidate retrieval]
 O --> C
 C --> L[Eligibility and deduplication]
 L --> B[Batch feature hydration]
 O --> B
 B --> R[LightGBM ranker]
 R --> N[Multi-task neural ranker]
 M --> N
 N --> V[Diversity / final authorization]
 V --> S[(Redis ranked session)]
 S --> P[First page]
```

The final ranking is online on refresh or cache miss; preparation is asynchronous. Do not train a model per user or regenerate feeds for every registered account. Train shared models periodically on historical impressions and outcomes, using point-in-time feature joins to avoid future-data leakage. Track model version, feature schema, quality, latency and rollback. Flink updates rolling counts, affinities and recent interactions continuously; store durable history in S3 and serving features in Redis/Cassandra. Embeddings are computed on tweet creation and user activity or periodic refresh. Keep embedding model versions compatible.

### Feature store example

```json
{
 "userId":"U101",
 "topicAffinity":{"technology":0.92,"sports":0.65},
 "likesLast24h":45,
 "userEmbedding":[0.21,0.82,-0.14],
 "featureVersion":17
}
```

Tweet features: age, language, topic, embedding, likes/reposts in recent windows, impression-normalized engagement. User-author features: sparse pair affinity, recent replies and interactions. Kafka events carry event ID, user, tweet, author, timestamp and type. Flink repartitions by user for user features, tweet for tweet features, pair for affinity, region/topic for trending. Deduplicate events, handle late arrivals and use checkpointed state. Viral tweet aggregations may need salted partial aggregation. Online store contains prepared features, not all historical events.

### Candidate retrieval and ranking

| Stage | Example size | Mechanism |
|---|---:|---|
| Following candidates | 600 | Hybrid timeline |
| Semantic candidates | 400 | Two-tower embeddings, HNSW |
| Social graph | 300 | Recent activity of followed accounts |
| Trending | 200 | Shared regional lists |
| Filtered candidates | 1000 | Eligibility, seen items, dedup |
| Light rank survivors | 300 | LightGBM |
| Heavy rank survivors | 100 | Multi-task neural network |
| Final session | 80 | Diversity, policy and quality |
| First page | 20 | Hydrated results |

Two-tower model learns user and tweet vectors in a common space; precompute tweet vectors and retrieve approximate nearest neighbors for the user vector. Limit candidate corpus by freshness where appropriate. Graph retrieval can use precomputed adjacency-based activity summaries rather than expensive online multi-hop traversal. Cold-start users get regional/language trending and exploration; new tweets get content embeddings and controlled exploration even without engagement history.

Fetch user features once and tweet/author/pair features in batches. Lightweight rank reduces heavy inference workload. Heavy model predicts like, repost, reply, dwell and negative feedback probabilities. Illustrative score = 2*P(like)+4*P(repost)+3*P(reply)-10*P(report). Weights are product decisions, not actual Twitter parameters. Diversity may reorder tweets from the same author rather than remove them; apply topic balance, freshness and quality constraints. Authorization is a hard filter, not a score penalty.

### Scaling inference

At 300M DAU and 10 refreshes/day, average refresh QPS is 34,722; at 3x peak ~104,167. With 1000 light-rank candidates, peak ~104M evaluations/sec before cache hits. These are a separate illustrative recommendation scenario, not the earlier capacity baseline. Batch model inference, shard feature stores, precompute embeddings, cache candidate pools and use CPU/GPU serving clusters. A sample serial budget: retrieval 60 ms, filtering 10, features 40, light rank 20, heavy rank 80, rerank 20, hydration 40 = 270 ms. This exceeds the ordinary 200 ms timeline target; optimize parallel stages, reduce candidate counts or set a separate ranked-feed SLO. Time out slow sources and fall back to an authorized chronological feed.

### Ranked pagination

Cache ordered IDs under feed:U101:S123 with short TTL (e.g. 5 min). Cursor includes signed session ID, viewer and next examined offset. Scroll reads next candidates without reranking; refresh generates a new session. Recheck lifecycle and permissions every page, refill from remaining candidates when filtered. Expired sessions require explicit refresh or documented continuation behavior. Impression logs record actual exposure, not merely generated candidates.

## 14. Deletion, privacy and authorization

```mermaid
flowchart TD
 D[Delete tweet] --> A[Authoritative DELETED version 2]
 A --> K[Durable CDC / Kafka]
 K --> S[Search cleanup]
 K --> C[Object cache invalidation]
 K --> P[Author index cleanup]
 K --> R[Recommendation eligibility]
 K --> M[Media revocation / GC]
 H[Home timeline IDs] --> V[Fresh lifecycle and policy check]
 A --> V
 V --> O[Return only authorized active tweets]
```

Delete by tweet ID after checking ownership. Mark authoritative record DELETED and advance version. Do not scan millions of home timelines. They contain references; during hydration skip deleted tweets. Example [T105,T101,T98] becomes [T105,T98] when T101 is deleted. TTL and bounded trimming eventually remove stale entries. Author index can be directly cleaned using author, bucket and tweet ID. If exact eager home cleanup is required, maintain a bucketed reverse locator of tweet ID to recipient, bucket and clustering key; this doubles fan-out bookkeeping and is not our default. Current followers are not an exact list of historical recipients.

Independent Kafka consumer groups update search, object caches, recommendation indexes and media references. Atomic version comparisons prevent old events resurrecting deleted state. Keep deletion markers long enough to cover retries/replay and ensure physical purge does not remove the only version fence prematurely. Media GC must check remaining references and retention obligations.

Private accounts, blocks and protected tweets require action-specific policy checks (VIEW, DISCOVER, REPOST). Store authoritative account policies in MySQL/Vitess and tweet lifecycle in Cassandra; approved follow/block state is authoritative in graph service. Use batch authorization and sufficiently fresh reads. Search/feed/vector indexes are candidate generators, not security boundaries. Cached positive permissions can be stale even after synchronous DB update; Redis Lua cannot atomically update MySQL and Cassandra. Define bounded revocation SLA or strict enforcement. Strict mode requires authoritative checks with appropriate consistency, fail-closed behavior, and coordination of in-flight responses where the contract requires it. LOCAL_QUORUM alone is not global strict revocation.

CDN validates signed scoped media grants before serving cached bytes; origin is private. Token expiry alone permits a revocation window. Use edge version checks/revocation registry for faster bounded revocation, or authoritative checks/coordinated barriers for strict revocation. Purge is not access control. Already delivered bytes cannot be recalled.

## 15. Multi-region design

GSLB routes to nearby healthy API regions. Regional Redis, search replicas and CDN edges reduce latency. Cassandra replicates across DCs; choose replication and consistency levels explicitly. Assign mutable records a home region with controlled failover and fencing; avoid conflicting active writers for relationships and policies. MySQL shard primaries own transactional writes. Regional Kafka replication requires event IDs, versions and replay handling. Local reads can lag remote writes; session routing or stronger consistency is needed for read-your-own-write across regions. During partitions, prioritize availability for public feed candidates but fail closed for permissions requiring fresh verification.

## 16. Partitioning summary

| Component | Routing key |
|---|---|
| Users | user_id |
| Username lookup | normalized username |
| Tweets | tweet_id |
| Author timeline | user_id + time bucket |
| Following | follower_id |
| Followers | followed_id + hash bucket |
| Home timeline | recipient_id + time bucket |
| Likes/reposts | relationship pair |
| Counter shards | counter_id + shard_id |
| Redis objects | entity ID |
| Redis timeline | recipient ID |
| Kafka lifecycle | tweet ID |
| Kafka relationship | pair ID |
| Fan-out jobs | tweet ID + follower bucket |
| Features | user, tweet or sparse pair |
| Search | tweet ID within time index |
| Media | managed object placement |

## 17. Failures and monitoring

| Failure | Response |
|---|---|
| Partial author write | Durable retry/reservation and reconciliation |
| Duplicate create | Stable idempotency mapping |
| CDC publisher down | Retain changes, resume checkpoint, reconcile |
| Worker crashes | Retry stable job and idempotent writes |
| Celebrity fan-out backlog | Pull mode, bounded jobs, backpressure |
| Redis lost | Reload Cassandra or rebuild recent feed |
| Stale follower index | Read-time membership and backfill |
| Delayed create after delete | Version fence and fresh lifecycle check |
| Hot object key | Local cache, replicas, coalescing |
| Counter loss | Rebuild from relationships and replay |
| Model unavailable | Authorized chronological fallback |
| Region failure | Controlled failover and session routing |
| Clock rollback | Safe ID generation wait/failure |

Monitor p95/p99 latency, cache hit rate, hot keys, Cassandra partition size and tombstones, CDC/Kafka lag, fan-out completion age, missing projections, counter reconciliation drift, ranking latency and feature freshness, deletion propagation and authorization denial/failure rates. Load test celebrity traffic and failure recovery, not just uniform average QPS.

## 18. Interview walkthrough (45 minutes)

Spend 5 min on requirements/capacity, 5 on architecture/APIs, 7 on data models, 12 on hybrid timelines and workers, 5 on engagement/search, 5 on recommendation pipeline, 6 on deletion/consistency/failures.

Key follow-ups: concurrent sorted-set updates are atomic individually; trim with Lua. Inactive users rebuild from author lists. Unfollow races require fresh membership. Celebrity pull creates shared read hotspots mitigated by caches. Hybrid cursor advances only past examined entries. Feed reconstruction cannot reproduce exact historical recommendations without snapshots. Repost dedup groups by original tweet while retaining actor attribution.

**Core principle:** authoritative entities and relationships are durable; timelines, counters, search indexes and recommendations are derived serving structures. Precompute useful references and features, perform expensive ranking only on reduced candidates, and enforce authorization independently of asynchronous propagation.

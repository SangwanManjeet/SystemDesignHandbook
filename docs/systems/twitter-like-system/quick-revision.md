---
status: draft
title: Twitter-like System — Quick Revision
tags:
  - social-network
  - timeline
---

# Twitter-like System — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

Reference architecture for interview preparation, not a description of Twitter's actual infrastructure.

## Requirements and scale

Post/delete tweets, like/unlike, repost/undo, follow/unfollow, keyword search, profile timeline, Following and For You feeds. Support media, cursor pagination, durable posts, read-your-own-write, low-latency reads and explicit privacy/deletion guarantees. Counts and feed propagation may be eventually consistent.

Assume 1B registered users, 250M DAU, 500M posts/day, 20 timeline requests/DAU/day, 5B likes/day and 200 follows/user. Average post QPS 5.8K, timeline and like QPS 58K each; peak at 5x. At 1 KB/post, five years requires 912.5 TB raw or 2.74 PB with three copies, excluding indexes/media. At 200 recipients/post, naive fan-out requires 100B inserts/day (~1.16M/s).

## Architecture

```mermaid
flowchart TD
 C[Clients] --> G[GSLB / Gateway / Rate limiter]
 G --> T[Tweet service]
 G --> S[Social graph service]
 G --> F[Timeline service]
 G --> E[Engagement service]
 G --> Q[Search service]
 T --> DB[(Cassandra tweets)]
 S --> SG[(Cassandra graph)]
 E --> M[(Sharded MySQL)]
 DB --> K[Kafka via reliable CDC]
 SG --> K
 M --> K
 K --> W[Fan-out workers]
 W --> H[(Cassandra home timelines)]
 W --> R[(Redis timeline cache)]
 K --> I[Search indexer]
 I --> ES[(Elasticsearch)]
 Q --> ES
 F --> H
 F --> R
 F --> ML[Recommendation service]
 K --> FL[Flink feature processing]
 FL --> FS[(Redis feature store)]
 ML --> FS
 ML --> ES
 G --> A[Authorization service]
 A --> P[(MySQL / Vitess policies)]
 C --> CDN[CDN]
 CDN --> B[(Private S3)]
```

## Data model and partitioning

| Store/table | Partition key | Purpose |
|---|---|---|
| MySQL/Vitess users | user_id | Profiles and account policies |
| Cassandra tweets_by_id | tweet_id | Authoritative content and lifecycle |
| tweets_by_user | user_id, month | Profile timeline, descending tweet ID |
| following_by_user | user_id | Membership and following list |
| followers_by_user | followed_id, hash(follower_id)%B | Reverse graph, avoid celebrity hotspots |
| home_timeline | recipient_id, month | Materialized tweet references |
| MySQL likes/reposts | hash(tweet_id,user_id) | Unique relationship and outbox |
| Redis counters | counter_id, shard_id | Distribute increments |
| Elasticsearch | tweet_id within time index | BM25 and vector retrieval |
| Kafka | entity ID or relationship pair | Ordering within entity |
| Fan-out jobs | tweet_id, follower bucket | Parallel delivery |
| Feature store | user_id / tweet_id / user-author pair | ML inference |

Use Snowflake-style IDs (timestamp, worker, sequence); handle clock rollback and worker ownership. IDs are approximately time ordered. Use stable bucket counts or versioned migrations; adding Cassandra nodes does not split a logical partition.

## Write path and read-your-own-write

Persist tweet by ID and author timeline before acknowledging success. Use idempotent writes and durable retry/reconciliation for partial failures; Cassandra cross-partition writes are not isolated transactions. Read both at LOCAL_QUORUM in the same DC (RF=3), bypass stale author caches using a session write token. Kafka/CDC asynchronously drives follower fan-out, search and recommendations. A Redis recent-write buffer is only an optimization, not a durable guarantee.

## Three timelines

| Timeline | Strategy |
|---|---|
| Profile | Chronological author index |
| Following | Hybrid push/pull |
| For You | Candidate retrieval + personalized ranking |

```mermaid
flowchart LR
 A[Ordinary authors] --> W[Fan-out on write]
 W --> M[Materialized recipient feed]
 B[Celebrity authors] --> P[Pull author timelines]
 M --> J[Merge and deduplicate]
 P --> J
 J --> V[Authorize and hydrate]
 V --> C[Client]
```

Push tweet IDs, not content, to active followers. Split jobs by follower bucket, page through recipients, checkpoint after durable writes, retry idempotently. Pull celebrity tweets at read time to avoid millions of writes per post. Classify by follower count, posting frequency, active audience and read/write cost. Use overlap/backfill during mode changes. Merge sorted sources with max heap: O(F + K log F). Cache recent celebrity timelines locally to avoid read hotspots. Rebuild inactive users' feeds from current follows and author timelines.

## Redis usage

Separate clusters for timeline sorted sets, tweet/user object cache, social graph, counters, rate limits, online features and ranked sessions. Use cache-aside, TTL jitter, request coalescing and local caches. Redis Cluster routes keys by hash slot; pipeline by node. Sorted sets store timestamp scores and fixed-width ID tie-breakers, not arbitrary 64-bit IDs as floating-point scores. Bound timeline length and retain durable Cassandra fallback.

## Delete, follow and engagement

Mark tweet DELETED with incremented version; CDC updates search, caches and author index. Home timelines retain IDs temporarily: batch-check authoritative lifecycle at hydration and skip deleted IDs. TTL/trim removes references later; no global reverse index required. A stale positive cache is not sufficient for strict revocation. Reposts reference original content and must check original visibility. Private media uses signed playback grants and CDN authorization before cache hits.

Follow writes update authoritative following table; CDC maintains bucketed reverse graph. Backfill recent posts on follow; filter stale entries on unfollow. Likes/reposts use unique relationship state and outbox; count only actual transitions, deduplicate events, aggregate dirty sharded counters asynchronously. Reposts also create timeline activities.

## For You runtime ranking

```mermaid
flowchart TD
 A[Activity events] --> K[Kafka / Flink]
 K --> F[(Online features)]
 K --> L[(S3 / Parquet training data)]
 L --> M[Offline model training]
 M --> R[Model registry]
 U[Feed request] --> C[Following + ANN + graph + trending candidates]
 C --> X[Filter and deduplicate]
 F --> X
 X --> S[LightGBM lightweight rank]
 S --> N[Multi-task neural rank]
 R --> N
 N --> D[Diversity and final authorization]
 D --> Z[(Redis ranked session)]
 Z --> P[First 20 tweets]
```

Precompute features and embeddings, not every user's final feed. Retrieve ~1500 candidates, filter to ~1000, light rank to 300, heavy rank to 100, diversify and return 20. User features fetched once; tweet/author features batch fetched. Model training is periodic; feature updates continuous; inference on refresh/cache miss. Scroll uses cached ranked session (e.g. 5 min). Diversity can reorder rather than discard. Fallback to authorized chronological feed.

## Pagination and failures

Chronological feeds use signed cursor with high watermark and last consumed ordering key (timestamp, ID); do not advance past unreturned eligible candidates. Ranked feeds use session ID and next examined offset. Reauthorize every page. Redis loss: reload durable feed or reconstruct. Kafka duplicates: idempotent versioned projections. Region failure: route to healthy region; use home-region ownership and explicit consistency for mutations. Strict deletion requires authoritative checks or coordinated revocation; bounded TTL is a different SLA.

## Interview cheat sheet

- Why two graph tables? Opposite traversal directions require different partition keys.
- Why hybrid fan-out? Avoid celebrity write amplification without making every read expensive.
- Why IDs in feeds? Shared content hydration and cheap logical deletion.
- Why separate Redis clusters? Independent scaling and failure isolation.
- Why two-stage ranking? Expensive inference only on reduced candidates.
- Why Kafka? Decouple durable writes from projections, not replace the source of truth.

**Mental model:** distribute writes, materialize useful references, hydrate in batches, rank only candidates, and enforce current permissions at serving boundaries.

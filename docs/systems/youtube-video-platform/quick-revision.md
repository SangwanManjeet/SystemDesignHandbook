---
status: draft
title: YouTube-like Video Platform — Quick Revision
tags:
  - video
  - cdn
  - recommendations
  - authorization
---

# YouTube-like System — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## 1. Requirements and scale

Upload, process, publish and stream videos; support adaptive quality, audio, subtitles, thumbnails, search, recommendations, subscriptions, comments, reactions and Ask AI with timestamp citations. Support public, unlisted and private videos. Optimize startup latency, buffering, durability and availability; define a separate revocation SLA. This is an interview reference architecture, not a description of proprietary YouTube internals.

Illustrative scale: 1M uploads/day at 500 MB = 500 TB/day original media; 10M concurrent viewers at 3 Mbps = 30 Tbps delivery; 4-second segments = 2.5M video segment requests/sec, excluding audio and retries. At 95% byte cache hit rate, origin delivery is about 1.5 Tbps. Transcoded storage is additional.

## 2. Architecture

```mermaid
flowchart TD
    C[Clients] --> G[GSLB / API gateway]
    G --> U[Upload service]
    U --> S[S3 originals]
    S --> Q[Kafka / task scheduler]
    Q --> W[FFmpeg / ASR / moderation workers]
    W --> M[S3 media and manifests]
    W --> P[Cassandra passages]
    W --> E[Elasticsearch vector and keyword indexes]
    W --> D[MySQL + Vitess metadata]
    G --> A[Video / feed / search / comments / AI APIs]
    A --> D
    A --> R[Redis]
    A --> E
    A --> P
    A --> B[Authorization service]
    B --> D
    C --> CDN[CDN edge / ISP caches]
    CDN --> M
    A --> T[Playback token]
    T --> C
    C --> K[Kafka activity events]
    K --> F[Flink / recommendation features / counters]
    F --> A
```

Media bytes bypass application servers. Private origin; authorize at the CDN before serving cached bytes.

## 3. Upload and playback

1. Create video ID and upload session; issue scoped multipart presigned URLs.
2. Client uploads directly to S3; completion verifies object size/checksum and commits processing state. Use durable events and reconciliation.
3. Scheduler fans out transcoding tasks by representation and aligned time ranges. FFmpeg produces H.264/VP9/AV1 video, AAC/Opus audio, thumbnails and subtitles. ASR generates timestamped transcripts.
4. Workers write immutable versioned objects; retry idempotently. Publish manifests only for complete, validated representations. Publish low quality first if policy permits; add higher qualities later.
5. Playback service authorizes and returns manifest plus short-lived token. Player selects HLS/DASH representation based on bandwidth, buffer and device; switches at aligned segment boundaries without metadata API calls.

CDN hierarchy: edge → regional cache/origin shield → S3. Cache popular segments on demand; prewarm selectively. Use separate thumbnail bucket/prefix and CDN policy because browsing produces many small image requests even without playback. Version thumbnail paths. CDN purge is not access control.

## 4. Storage and partitioning

| Data | Technology | Partition key |
|---|---|---|
| Users | MySQL + Vitess | user_id |
| Channels | MySQL + Vitess | channel_id |
| Videos and policies/ACL | MySQL + Vitess | video_id |
| Channel video listing | MySQL + Vitess | channel_id |
| Reactions | Sharded MySQL | hash(video_id,user_id) |
| Comments by ID | Cassandra | comment_id |
| Recent comments | Cassandra | video_id, time bucket, write shard |
| Replies | Cassandra | parent_comment_id; bucket if hot |
| Watch history | Cassandra | user_id, time bucket |
| Kafka activity | Kafka | user_id or playback session |
| Reaction events | Kafka | video_id,user_id |
| Counter shards | Redis | counter_id, shard_id |
| Feed/features | Redis + Cassandra | user_id |
| Search | Elasticsearch | video_id |
| Passages | Cassandra | video_id, language, version, optional bucket |
| Vector index | Elasticsearch | passage ID / video routing |
| Media | S3 | managed object placement |

Vitess scales MySQL: VTGate parses SQL, VSchema/Vindex maps keys to keyspace IDs, topology maps ranges to shards, VTTablet manages MySQL access, VTOrc assists failover, VReplication supports online resharding. Each shard has its own primary. Cross-shard queries are expensive; local indexes do not automatically provide global routing.

Video-ID sharding supports direct playback metadata lookup. Maintain channel-to-video projection via CDC for channel listing. Batch hydrate IDs from other services using Redis and targeted database queries; avoid N+1 calls.

## 5. Recommendations and search

```mermaid
flowchart LR
    A[Activity events] --> K[Kafka] --> F[Flink]
    F --> O[Online features]
    F --> H[S3 historical data]
    H --> T[Offline model training]
    T --> R[Ranking model]
    O --> C[Candidate retrieval]
    C --> R --> P[Policy and diversity filters]
    P --> L[Cached feed IDs]
```

Do not regenerate feeds for billions of users periodically. Train shared models offline; update active-user features continuously; retrieve and rank on demand, cache briefly. Candidate generation uses collaborative filtering, content similarity, two-tower embeddings/ANN, subscriptions and trending. Reduce billions of videos to ~1,000 candidates, rank with predicted watch time/satisfaction, then re-rank for diversity and eligibility. Cold start: language, region, trending and content embeddings plus exploration. Subscription feed: hybrid fan-out on write/read for ordinary/celebrity channels. Feed cursor = feed ID + offset; reauthorize each page.

Search: CDC updates document-sharded Elasticsearch indexes; BM25 + semantic relevance + freshness; shard-local Top-K merged by coordinator. Use stable search-after cursor and point-in-time snapshot where needed. Authorization is separate from ranking.

## 6. Comments, reactions and views

`comments_by_id` is authoritative for edit/delete/report/direct lookup; `comments_by_video` is a CDC projection ordered by timestamp. Time buckets bound partition size; write shards spread viral traffic. Fetch latest candidates per shard and k-way merge; global cursor `(created_at, comment_id)` avoids skipping discarded candidates. Replies loaded on demand. Materialize top comments periodically using scores and local Top-K. Batch hydrate distinct author IDs and counters; do not copy mutable profiles into every comment.

Likes: unique `(video_id,user_id)` relationship; CDC emits actual changes; Kafka consumer deduplicates events and updates Redis signed counter shards + bucket-local dirty set atomically. Double-buffer dirty sets, aggregate periodically, persist totals to Cassandra. Rebuild from authoritative relationships or consistent checkpoint/replay. Views use session telemetry, qualification and abuse checks before counting; do not count every playback start.

## 7. Ask AI

ASR transcript in S3 (JSON/WebVTT) → overlapping 200–400-token passages → embeddings. Passage record contains `passage_id, video_id, language, transcript_version, start_ms, end_ms, text`. Vector record carries embedding and IDs/timestamps. Current-video questions can use exact similarity over hundreds of passages; global search uses ANN + keyword retrieval. Authorize candidates before fetching text or sending it to reranker/LLM. Return grounded answer and timestamp; player seeks using manifest. Visual questions may need frame embeddings.

## 8. Privacy and authorization — critical interview topic

```mermaid
flowchart TD
    O[Owner changes PUBLIC to PRIVATE] --> DB[MySQL policy V2 + outbox transaction]
    DB --> K[Kafka keyed by video ID]
    K --> ES[Search index update]
    K --> F[Feed eligibility update]
    K --> V[Vector metadata update]
    K --> C[Policy cache / CDN revocation]
    S[Search / feed / AI candidates] --> A[Batch authorization]
    A --> DB
    A --> R[Return authorized content only]
    P[Playback token] --> E[CDN validates token and revocation]
    E --> M[Shared media cache / private S3]
```

Policy store holds owner, visibility, ACL, status, action permissions and monotonic version. DISCOVER differs from VIEW (unlisted links). Kafka independent consumer groups update projections; compare versions atomically to reject stale events. Outbox prevents lost notifications. **Propagation is cleanup; enforcement is security.**

| Component still stale after V1 → V2 | Enforcement |
|---|---|
| Elasticsearch returns V101 | Batch DISCOVER check before returning metadata/snippets |
| V101 in a million cached feeds | Lazy filter IDs on read; no million-key rewrite |
| Vector index returns private passage | Authorize before fetching text or LLM context |
| Cached AI answer | Reauthorize all source videos and reused history |
| Comments | Check parent video permission |
| CDN cached segment | Validate token and revocation before cache hit |

Redis policy cache can itself be stale. For strict checks use authoritative primary/current policy, fail closed if unavailable. Bounded staleness requires fresh refills, fixed TTL and no stale-on-error allows. A 10s policy TTL plus 60s token lifetime can imply ~70s revocation delay. Version comparison alone does not establish freshness. For strict revocation after confirmation, coordinate serving boundaries or use authoritative checks; handle in-flight requests and unreachable edges. Already delivered bytes cannot be revoked. Signed tokens alone do not immediately revoke old grants. CDN token validation can share identical cached bytes across viewers; origin is private.

## 9. Failure and interview checklist

| Failure | Response |
|---|---|
| Upload/worker crash | Resume multipart / retry idempotent task |
| Partial transcode | Publish only validated complete representations |
| Viral video | CDN shield, request coalescing, local metadata cache |
| Kafka outage | Durable outbox, replay and reconcile |
| Stale policy projection | Authoritative check or explicit bounded freshness |
| Region failure | GSLB, replicated metadata/media, quorum-aware failover |
| Recommendation unavailable | Eligible trending/subscription fallback |
| Redis loss | Rebuild derived caches/counters |

Monitor startup latency, rebuffer ratio, CDN byte hit rate, processing backlog, per-shard load, Kafka lag, feed latency, authorization errors and revocation lag. Explain media/control path separation, access-pattern sharding, on-demand recommendation, and authorization before serving. All capacity and timing numbers are illustrative.

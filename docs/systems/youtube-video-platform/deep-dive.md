---
status: draft
title: YouTube-like Video Platform — Interview Deep Dive
tags:
  - video
  - cdn
  - vitess
  - recommendations
  - rag
  - authorization
---

# YouTube-like System — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

## 1. Scope and requirements

Design a global video-on-demand platform. Users upload videos, publish them, browse personalized feeds, search, watch at adaptive quality, comment, react and ask questions grounded in video transcripts. Support multiple languages, subtitles, thumbnails, public/unlisted/private visibility and content moderation. Live streaming, advertising auctions and copyright matching are extensions, not the primary scope.

Separate media delivery from application APIs. Optimize time to first frame, rebuffering, durable uploads, regional availability, search freshness and recommendation relevance. Define privacy revocation separately from ordinary eventual consistency. All technologies, traffic estimates and timings below are reference design choices, not claims about YouTube's current proprietary architecture.

## 2. Capacity estimation

| Metric | Illustrative assumption / result |
|---|---|
| Uploads/day | 1 million |
| Average original | 500 MB |
| Original ingest | 500 TB/day, ~5.8 GB/s average |
| Concurrent viewers | 10 million |
| Mean delivered bitrate | 3 Mbps |
| CDN throughput | 30 Tbps |
| Segment duration | 4 seconds |
| Video segment requests | 2.5 million/sec |
| Byte cache hit rate | 95% |
| Origin throughput | 1.5 Tbps |
| Average video length | 10 minutes |
| Four output representations | 40M representation-minutes/day |

Audio, manifests, retries, replication, thumbnails, backups and peak multipliers are additional. If four output bitrates total 10 Mbps, ten minutes of output consume about 750 MB per upload, excluding audio and overhead. Storage and delivery dominate metadata bytes. Transcoding capacity depends on codec, resolution and measured processing speed: at real-time speed, 40M representation-minutes/day requires about 27,778 concurrent equivalent encoding slots. GPU acceleration and faster/slower presets change that number.

## 3. High-level architecture

```mermaid
flowchart TD
    C[Web / mobile / TV] --> G[GSLB / regional gateway]
    G --> U[Upload API]
    G --> A[Video / user / search / feed / comment / AI APIs]
    U --> O[S3 originals]
    U --> D[MySQL + Vitess]
    D --> K[Kafka CDC / outbox]
    K --> J[Task scheduler / RabbitMQ]
    J --> W[Transcode / ASR / moderation workers]
    W --> M[S3 processed media]
    W --> P[Cassandra passage store]
    W --> E[Elasticsearch indexes]
    W --> D
    A --> D
    A --> R[Redis caches]
    A --> E
    A --> P
    A --> X[Cassandra comments / activity]
    A --> B[Authorization service]
    B --> D
    A --> T[Playback token and manifest]
    T --> C
    C --> CDN[CDN edge / ISP cache]
    CDN --> M
    C --> L[Kafka telemetry]
    L --> F[Flink / feature store / counters]
    F --> A
```

The gateway handles authentication, rate limiting and routing. Upload service owns upload sessions. Video service owns lifecycle and metadata. Workers process media asynchronously. Playback service issues scoped grants. CDN serves bytes directly. Search and feed services select candidate IDs, then hydrate metadata and authorize. Separate services can scale independently.

## 4. API and upload flow

| Endpoint | Purpose |
|---|---|
| POST /videos/uploads | Allocate video and multipart session |
| POST /videos/{id}/complete | Complete upload and request processing |
| GET /videos/{id} | Authorized metadata |
| POST /videos/{id}/playback | Manifest and scoped playback grant |
| PATCH /videos/{id}/privacy | Owner-authorized policy change |
| GET /search?q=...&cursor=... | Ranked results |
| GET /feed?cursor=... | Personalized feed |
| GET /videos/{id}/comments | Paginated comments |
| PUT /videos/{id}/reaction | Set desired reaction state |
| POST /videos/{id}/ask | Grounded answer with citations |

The upload API creates a video ID and durable upload session, issues short-lived presigned multipart URLs for specific object/part operations. The client uploads directly to S3 and supplies part identifiers to complete the multipart upload. Verify ownership, object size and supported checksum; do not treat multipart ETag as a whole-file MD5. Complete is idempotent. An object-created event and reconciliation job recover missed completion notifications. Incomplete sessions expire and multipart parts are cleaned up.

```mermaid
sequenceDiagram
    participant C as Client
    participant U as Upload API
    participant D as Metadata DB
    participant S as S3
    participant Q as Scheduler
    C->>U: Create upload session
    U->>D: Persist video and session
    U-->>C: Scoped multipart URLs
    C->>S: Upload parts directly
    C->>U: Complete session
    U->>S: Complete and verify object
    U->>D: Commit processing state and outbox
    D-->>Q: CDC / durable event
    Q-->>C: Status available via API
```

## 5. Distributed transcoding and media packaging

A codec compresses media (H.264, VP9, AV1, AAC, Opus); a container packages encoded streams (MP4/fMP4, WebM); HLS/DASH describe how to deliver representations and segments. Storage chunks used internally by S3 are unrelated to playable media segments.

For a four-hour 4K video, probe the source, establish timeline and keyframe boundaries, then split work into independently decodable time ranges with necessary preroll. Transcode each range into selected bitrate/resolution representations. Use aligned output keyframes and common presentation timestamps across representations; audio may be encoded as a continuous track or with carefully aligned timestamps and priming handling. Validate duration, decodeability, A/V sync and segment boundaries before publication. Arbitrarily cutting compressed input at byte offsets is incorrect. Parallel encoding may require overlap or quality trade-offs at boundaries.

```mermaid
flowchart TD
    S[Original S3 object] --> P[Probe and plan time ranges]
    P --> Q[Durable scheduler]
    Q --> A[Range 0 / representations]
    Q --> B[Range 1 / representations]
    Q --> C[Range N / representations]
    P --> D[Audio / subtitles / thumbnails]
    A --> V[Validate and assemble]
    B --> V
    C --> V
    D --> V
    V --> M[Publish versioned manifests]
    M --> R[Update video READY]
```

Task identity: `(video_id, processing_generation, representation, range_id)`. Scheduler stores state, attempt, lease and fencing token. RabbitMQ delivers at least once; workers use immutable attempt output paths and conditional completion. A failed range retries independently. A coordinator validates all required ranges, publishes a complete representation playlist, then atomically updates the authoritative manifest pointer. Never let stale workers overwrite the active generation. Original and processed objects have separate retention policies.

Video lifecycle: UPLOADING → PROCESSING → READY → PUBLISHED; FAILED/BLOCKED/DELETED as appropriate. Individual representation status can be PENDING/RUNNING/READY/FAILED. Publish 360p once validated and moderation allows; add 720p/4K via new master manifest version. A failed optional representation need not make the whole video unavailable.

Example object layout:

```text
originals/V101/source.mp4
media/V101/g3/master.m3u8
media/V101/g3/720p/init.mp4
media/V101/g3/720p/seg-0001.m4s
media/V101/g3/audio/en/playlist.m3u8
transcripts/V101/v2/en.vtt
transcripts/V101/v2/en.json
thumbnails/V101/v4/medium.webp
```

Example HLS master playlist (simplified):

```text
#EXTM3U
#EXT-X-STREAM-INF:BANDWIDTH=700000,RESOLUTION=640x360
360p/playlist.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=2500000,RESOLUTION=1280x720
720p/playlist.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=5000000,RESOLUTION=1920x1080
1080p/playlist.m3u8
```

Player measures throughput and buffer, chooses supported representation, fetches segments, switches at aligned boundaries and seeks by timeline. It does not call metadata API for every quality change. Separate audio/subtitle groups are referenced by manifests. Segment duration trades request overhead against startup, switching and seek granularity.

## 6. CDN and thumbnails

CDN routing chooses nearby healthy edge, potentially inside ISP networks. Edge cache miss goes to regional cache/origin shield, then private S3 origin. Request coalescing prevents many simultaneous misses from stampeding origin. Cache by immutable object identity and representation; do not include viewer-specific token in shared media cache key after validating access. Popularity varies by geography, quality and segment: the first segments may be hotter than later ones. Use on-demand caching, selective prewarming, size-aware eviction and admission rather than copying every video to every edge.

Thumbnails use separate bucket/prefix and CDN behavior because homepage browsing generates many small random reads even without video playback. Use WebP/AVIF/JPEG variants and versioned paths. Store references in metadata, not image bytes in MySQL or Redis. Private thumbnails, manifests, subtitles and preview sprites need the same access policy as media.

## 7. Metadata, Vitess and partitioning

Use separate logical databases for users, channels and videos. Relational metadata benefits from constraints and transactional lifecycle updates; read-heavy alone does not imply NoSQL. Cassandra fits predictable high-volume activity queries. RDS is a managed relational service, not a database model.

```sql
CREATE TABLE users (
    user_id BIGINT PRIMARY KEY,
    display_name VARCHAR(100), avatar_path VARCHAR(1024),
    status VARCHAR(20), created_at TIMESTAMP
);
CREATE TABLE channels (
    channel_id BIGINT PRIMARY KEY, owner_id BIGINT,
    channel_name VARCHAR(255), created_at TIMESTAMP
);
CREATE TABLE videos (
    video_id BIGINT PRIMARY KEY, channel_id BIGINT, owner_id BIGINT,
    title VARCHAR(500), description TEXT, duration_seconds INT,
    processing_status VARCHAR(20), manifest_path VARCHAR(1024),
    thumbnail_path VARCHAR(1024), published_at TIMESTAMP
);
CREATE TABLE channel_videos (
    channel_id BIGINT, published_at TIMESTAMP, video_id BIGINT,
    PRIMARY KEY (channel_id, published_at, video_id)
);
```

Shard users by user ID, channels by channel ID, videos by video ID. A creator-based video shard would concentrate all of a popular creator's videos; video-ID sharding distributes point lookups. A single viral video can still be a hot key, so cache metadata. Channel listing is a different access pattern: maintain `channel_videos` keyed by channel ID through versioned CDC; fetch video IDs with keyset pagination and batch hydrate. A local secondary index on channel_id does not route queries across video shards. User email uniqueness and owner-to-channel listing similarly need appropriate lookup structures if required.

### Vitess internals

```mermaid
flowchart TD
    A[Application SQL client] --> G[VTGate query router]
    G --> V[VSchema / Vindex]
    V --> T[Topology service]
    G --> S1[VTTablet shard -80]
    G --> S2[VTTablet shard 80-]
    S1 --> M1[MySQL primary and replicas]
    S2 --> M2[MySQL primary and replicas]
    O[VTOrc] --> M1
    O --> M2
    R[VReplication] --> M1
    R --> M2
```

Vitess originated at YouTube and provides MySQL-compatible routing, pooling and shard management. VTGate parses SQL; VSchema describes tables and Vindexes; a primary Vindex maps a key to a keyspace ID; topology maps keyspace ranges to shards. VTTablet mediates access to an individual MySQL instance. VTOrc assists failure recovery. VReplication supports copying data and streaming changes during resharding. A query `WHERE video_id = 101` targets the shard owning its keyspace ID. `WHERE channel_id = 501` without a suitable routing index may scatter. Each shard has a primary; adding replicas scales reads, not primary writes. To split shards, copy data, catch up changes, validate, switch traffic and retire old shards. Cross-shard transactions and joins have costs and limitations; colocate operations requiring atomicity.

## 8. Recommendations and feed generation

Do not periodically score every video for every user. Two billion users times one billion videos is 2e18 pairs. Use shared models, online features and candidate retrieval. YouTube's published historical two-stage recommendation approach motivates this reference design, not a claim about its current models.

```mermaid
flowchart TD
    A[Impressions / watch / likes / skips] --> K[Kafka keyed by user ID]
    K --> F[Flink feature extraction]
    F --> O[Redis / Cassandra online features]
    F --> H[S3 Parquet training data]
    H --> T[Spark / PyTorch training]
    T --> M[Versioned model registry]
    O --> C[Candidate generation]
    C --> R[Online ranking]
    M --> R
    R --> D[Diversity / policy / freshness]
    D --> L[Feed IDs cached by user]
```

Events contain event ID, user ID, video ID, playback session, timestamp, watch duration, impression and device context. Deduplicate events; process user activity by user ID, session telemetry by session ID. Flink updates recent interests and aggregates; offline data trains shared models. Use feature/model versioning and monitor training-serving skew.

Candidate sources: collaborative filtering (similar users/items), content similarity (title, transcript, topics), subscriptions, trending, recent interests and exploration. Two-tower model maps user features and video features to embeddings in a shared space. Precompute video embeddings; compute user embedding from recent activity; ANN retrieves nearest candidates. Merge and deduplicate ~1,000 candidates, then use richer ranking model to predict watch time, satisfaction, clicks and skips. Re-rank for diversity, safety, freshness and authorization. Top-K heap is a possible selection mechanism. Model training can run hours/days, feature updates seconds/minutes, feed inference on demand. These frequencies are illustrative.

Example workload: 400M daily active users opening homepage five times/day = ~23,148 requests/sec average. At 60% feed cache hit rate, ~9,259 ranking requests/sec; 1,000 candidates each gives ~9.26M candidate scores/sec. Batch inference and precompute for likely active users. Cache ranked IDs under `feed:{user}:home`, with feed ID, generation timestamp, model version and short TTL. Cursor references feed ID and offset; expired snapshots regenerate. Always reauthorize before serving each page. Cold-start users receive language/region/trending and onboarding interests; new videos use content embeddings and controlled exploration. Subscription feed can fan out on write for ordinary channels and merge celebrity-channel recent videos on read.

## 9. Distributed search

CDC from video metadata and transcript pipeline updates Elasticsearch documents. Store video ID, title, description, language, topics, searchable transcript excerpts and eligibility metadata. Lucene maintains inverted postings and document statistics; BM25 combines term frequency, inverse document frequency and length normalization. Hybrid semantic retrieval can add embeddings; rank using relevance, freshness and quality signals. Document-based sharding lets each shard score locally and return Top-K; coordinator merges results. Scores must be comparable (global statistics or suitable reranking when needed). Use search_after with stable tie-breaker and point-in-time snapshot for pagination. Do not advance past unreturned eligible candidates. Cache popular nonpersonalized query candidates briefly, not unchecked final results. Apply authorization before exposing titles, snippets, counts or facets that reveal protected resources.

## 10. Comments and cross-service joins

Cassandra tables are designed by access pattern. Keep authoritative direct lookup and read projections.

```sql
CREATE TABLE comments_by_id (
    comment_id uuid PRIMARY KEY, video_id bigint, user_id bigint,
    parent_comment_id uuid, time_bucket text, write_shard int,
    created_at timestamp, text text, status text, version bigint
);
CREATE TABLE comments_by_video (
    video_id bigint, time_bucket text, write_shard int,
    created_at timestamp, comment_id uuid, user_id bigint,
    text text, status text, version bigint,
    PRIMARY KEY ((video_id, time_bucket, write_shard), created_at, comment_id)
) WITH CLUSTERING ORDER BY (created_at DESC, comment_id DESC);
CREATE TABLE replies_by_comment (
    parent_comment_id uuid, created_at timestamp, comment_id uuid,
    user_id bigint, text text,
    PRIMARY KEY ((parent_comment_id), created_at, comment_id)
);
```

`comments_by_id` supports edit/delete/report/direct links and resolves parent video authorization. `comments_by_video` needs video, bucket, shard and clustering keys; comment ID alone cannot efficiently locate it. A lightweight locator is an alternative with two reads; structured IDs couple identity to storage routing. Use reliable CDC and idempotent version-aware projections, reconciliation and tombstones. Cassandra does not provide general cross-partition relational transactions. Top-level comments only in listing; replies separately, bucket/shard hot threads if needed.

Time bucket bounds partition size; write shard distributes simultaneous viral writes. Fetch candidates from each current bucket shard, merge sorted streams with a heap, return 20. Cursor includes video, bucket, last emitted `(created_at, comment_id)`, sort and optional high-watermark; move to older buckets when exhausted. Use a stable shard layout for each bucket. Top comments use periodically computed scores (likes, replies, recency, moderation), local Top-K and merged materialized list in Redis; avoid updating one hot sorted set on every reaction.

### Attach user information

Comment store contains author IDs, not mutable profile copies. For 100 comments by 60 users, deduplicate IDs and make one batch profile request instead of 60 individual requests. User service uses Redis cluster-aware parallel GETs (cross-slot MGET is not generally available), then VTGate targeted batch queries for misses. Merge with hash map; batch fetch counters in parallel. Avatar bytes served by CDN. Deleted or restricted profiles use appropriate placeholders.

```javascript
async function hydrateComments(comments) {
    const ids = [...new Set(comments.map(c => c.userId))];
    const [profiles, counts] = await Promise.all([
        userService.batchGetPublicProfiles(ids),
        counterService.batchGet(comments.map(c => c.commentId))
    ]);
    const byId = new Map(profiles.map(p => [p.userId, p]));
    return comments.map(c => ({ ...c,
        author: byId.get(c.userId) ?? null,
        likeCount: counts[c.commentId] ?? null
    }));
}
```

Denormalizing names into every comment creates massive write amplification when a profile changes. Cached profile hydration is the recommended hybrid. Same pattern applies to feed, search, subscriptions and history.

## 11. Likes, views and counters

Authoritative reaction table has unique `(video_id,user_id)` identity and reaction type. Shard by composite hash, not video ID alone. Atomic desired-state update avoids duplicate API increments; CDC emits actual transitions (LIKE to DISLIKE produces -1 like and +1 dislike). Kafka key is relationship identity, not viral video alone. Consumer uses stable event ID and routing generation to deduplicate retries. Redis counter shard keys share bucket hash tags with dedup and dirty keys so Lua can update atomically. TTL dedup only protects bounded replay; durable processing state or reconciliation is required for stronger recovery.

Dirty sets per storage bucket avoid global hot key. Rotate active into processing atomically, preserve new updates and retry unfinished batches. Route coalesced IDs to aggregation owner keyed by counter ID. Sum signed shard contributions plus base count, publish versioned absolute total to Redis and Cassandra. Expansion adds zero-valued shards; contraction fences/drains old shards, folds frozen values into durable base count and atomically changes included shard list. Preserve retry routing and dedup across cutover. Rebuild from authoritative relationships or consistent snapshot plus event offsets; aggregate alone is not a replay checkpoint. Do not update main video row per reaction.

Views differ: player sends session start/heartbeat/seek/pause events; Flink groups by playback session and validates qualifying views, deduplicates and filters abuse. Define qualification rules in interview rather than assume YouTube's private criteria. Aggregate views asynchronously. ClickHouse can store analytical summaries; separate analytics from playback critical path.

## 12. Passage store and Ask AI

ASR produces timestamped utterances. Store canonical JSON and WebVTT in S3. Chunk into overlapping semantic passages (~200–400 tokens) preserving original start/end timestamps. Cassandra stores text for targeted retrieval; Elasticsearch stores vector and keyword indexes. A passage store is a logical serving layer, not a particular database product. Small deployments may keep text directly in Elasticsearch instead.

```sql
CREATE TABLE passages_by_video (
    video_id bigint, language text, transcript_version int,
    start_ms bigint, passage_id uuid, end_ms bigint, text text,
    PRIMARY KEY ((video_id, language, transcript_version), start_ms, passage_id)
);
```

For very long recordings add time bucket. Vector document contains passage ID, video ID, language, transcript version, start/end timestamps, embedding model version, embedding, policy reference and indexed visibility/version. Return complete passage locator (including start_ms) to retrieve Cassandra row. Example P102 belongs to V101, 630000–660000 ms, text explains Redis hash slots. Embedding is not reversible text and does not enforce privacy.

```mermaid
flowchart TD
    Q[Question and video ID] --> A[Initial authorization]
    A --> E[Query embedding]
    E --> V[Hybrid vector / keyword candidates]
    V --> B[Batch current policy checks]
    B --> P[Fetch authorized passage text]
    P --> C[Secure context builder]
    C --> L[LLM]
    L --> R[Answer and timestamp citations]
```

Current-video question: authorize first, restrict retrieval to video and transcript version. Exact vector similarity over a few hundred passages may suffice; global search uses distributed ANN/HNSW plus lexical retrieval. Authorize before fetching text or passing to external reranker/model. Return answer with video ID, passage ID and start/end seconds; frontend seeks via player timeline. Word-level alignment improves precision. Visual questions require frame/OCR or multimodal embeddings, not transcript alone. Cache answers only with source provenance and reauthorization. Revalidate reused conversation context and citations. If policy changes during generation, recheck before delivery; strict streaming revocation needs coordination or buffered output.

## 13. Authorization: source of truth and policy propagation

The most important distinction is enforcement versus propagation. A search index, cached feed or vector index may retain a private video internally, but must not expose it. Store authoritative policy and ACL colocated by video ID in MySQL/Vitess. Separate actions DISCOVER, VIEW, READ_COMMENTS, COMMENT, ASK_AI, EDIT. Unlisted videos can be viewable via link without being discoverable. Identity comes from verified authentication context, not client-supplied user ID. Group membership, region, age, moderation and entitlement can also affect decisions.

```sql
CREATE TABLE video_policy (
    video_id BIGINT PRIMARY KEY, visibility VARCHAR(20),
    authorization_version BIGINT, comments_enabled BOOLEAN,
    ai_enabled BOOLEAN, updated_at TIMESTAMP
);
CREATE TABLE video_acl (
    video_id BIGINT, principal_id BIGINT, principal_type VARCHAR(20),
    permission VARCHAR(20),
    PRIMARY KEY (video_id, principal_id, principal_type, permission)
);
```

Example: V101 owned by U101 is PUBLIC version 1. Owner makes it PRIVATE and shares with U205. Transaction checks owner permission, updates policy and ACL, increments version to 2, inserts outbox record on same shard, commits. CDC/outbox publishes full policy snapshot or change notification to Kafka keyed by video ID. Each downstream service has its own consumer group; instances within a group share partitions. Consumers compare versions atomically, retry and reconcile. If receiving deltas rather than snapshots, handle gaps by fetching authoritative state. Kafka failure does not lose committed outbox intent.

```mermaid
flowchart TD
    O[Owner privacy request] --> D[Policy and outbox transaction]
    D --> K[Kafka policy changes]
    K --> S[Search consumer]
    K --> F[Feed eligibility consumer]
    K --> V[Vector consumer]
    K --> A[Authorization cache consumer]
    K --> C[CDN revocation consumer]
    K --> I[AI cache consumer]
```

### Worked timeline

| Time | State |
|---|---|
| 10:00:00 | MySQL commits PRIVATE V2; derived stores still PUBLIC V1 |
| 10:00:01 | Authorization cache receives invalidation |
| 10:00:03 | CDN edge registry receives V2 |
| 10:00:05 | Elasticsearch refresh reflects update |
| 10:00:08 | Vector index updated |
| Later | Cached feeds expire; AI cache cleanup |

Delays are examples, not guarantees. A consumer can be down for hours. At 10:00:02 a search may still return V101 as candidate; the current authorization check rejects it. At that same time an old CDN token may still work if the edge has not learned V2. This is why we define revocation guarantees per serving boundary, not merely Kafka latency.

### Search and feed enforcement

Elasticsearch prefilters indexed visibility to reduce work, returns candidate IDs. Search service batch checks DISCOVER with current policy before hydrating titles/snippets/thumbnails or returning results. Overfetch to replace rejected candidates; avoid skipping eligible unreturned candidates in pagination. Counts/facets must not reveal private content. Search consumer removes or marks document private; stale indexing events must not resurrect it.

Feed cache stores ranked IDs. V101 may be in a million feeds. Do not rewrite a million keys: filter on read with batch DISCOVER checks, hydrate only allowed videos. Consumer updates shared eligibility and candidate indexes, prevents future recommendations; old feeds expire naturally. A reverse index is optional for eager cleanup, not required for security. Comments check parent video permission even for direct comment IDs. No need to rewrite thousands of comment rows.

### Authorization service and cache consistency

Stateless authorization cluster evaluates policy, ACL and action. Batch API accepts video IDs and action; user identity comes from trusted context. Cache shared policy by video ID rather than every user-video pair. Redis keys `policy:{V101}` and `acl:{V101}` can share a hash slot for atomic local updates. Cache entries must represent a coherent policy/ACL snapshot. A missing ACL must not be interpreted as public access. Group membership changes require their own freshness/version handling.

Three models:

- Eventual: update DB, publish event, invalidate cache. Unsafe for strict revocation because positive permissions may remain stale.
- Bounded: fixed policy TTL, fresh authoritative refills, no stale-on-error allows, version-aware writes and invalidation. Define maximum age including local caches, network delay and clock skew. If policy TTL is 10s and token lifetime 60s, a stale policy could issue a token just before expiry, yielding roughly 70s exposure plus timing margins. Do not reset TTL on stale reads.
- Strong: read authoritative current policy and ACL from primary with appropriate consistency/failover guarantees. Fail closed if unverifiable. A fresh check protects that decision, not automatically all subsequent delivery; handle concurrent revocation and in-flight work.

Synchronous DB + Redis dual write is not atomic. Redis Lua cannot update MySQL. An old refill can race invalidation; preserve version watermark/tombstone and reject older fills, or bypass cache for strict checks. Versioning prevents V3 from overwriting V4, but cannot tell whether V5 exists. Batch checks reduce RPC count, not necessarily database work. At 100K feed requests/sec with 50 candidates, there are 5M evaluations/sec; shared policy caching, batching and local replicas with explicit freshness help scale. Hot public policies may need replicated read structures.

## 14. CDN authorization and revocation

All potentially revocable media uses private S3 origin and an edge authorization gate from the beginning, even while public. Otherwise previously issued unrestricted URLs can bypass later policy changes. Playback service checks VIEW and issues a signed scoped grant with video ID, allowed paths, expiry, policy version and optionally session/subject binding. A bearer token is transferable unless additional binding is enforced. Signed cookies can cover multiple HLS/DASH segments. CDN verifies signature, expiry, scope and revocation before serving any cache hit. Custom version checking requires explicit edge logic; ordinary signed URLs do not automatically check a policy version.

```mermaid
sequenceDiagram
    participant C as Client
    participant P as Playback API
    participant A as Authorization service
    participant E as CDN edge
    participant S as Private S3
    C->>P: Request playback
    P->>A: VIEW check
    A-->>P: Allow V1
    P-->>C: Manifest and signed token V1
    C->>E: Segment and token
    E->>E: Validate token and current revocation state
    opt Cache miss
        E->>S: Fetch object
        S-->>E: Media bytes
    end
    E-->>C: Authorized segment
    Note over A,E: Policy changes to V2, distribute revocation
    C->>E: Old token V1
    E-->>C: Deny after V2 enforced
```

Cache key is media identity, not token, after authorization. Multiple authorized viewers share identical cached bytes. CDN purge alone does not prevent origin refetch; private origin alone does not prevent unauthorized cache hits. Protect thumbnails, subtitle tracks, manifests and preview images too. Avoid unrestricted browser caching of protected responses where revocation matters.

Example: token issued at 10:00, expires 10:05; video private at 10:01. Signature remains valid for four minutes. Short-lived tokens bound the window only if issuance checks are fresh. Edge registry stores latest policy version and rejects older grants after update. If registry is stale, old grants can still work. For bounded SLA, enforce registry freshness or fall back to authoritative checks; fail closed when freshness cannot be verified. For strict SLA, check authoritative revocation per request or coordinate a revocation barrier.

At 1M concurrent viewers and 4s segments, per-segment remote checks cost 250K/sec (video only). 60s token refresh costs ~16,667/sec, a 15x reduction. Local signature verification still happens per request. This is why edge enforcement is valuable.

### Strict revocation after owner confirmation

Define requirement: no new unauthorized serving decision after successful privacy confirmation. Install authoritative deny, stop new grants, advance version, enforce at all serving boundaries, verify required edges have caught up or are isolated/fail closed, then acknowledge. Use leases/freshness barriers so unreachable edges cannot continue serving indefinitely. If requirement also covers already in-flight responses, drain/cancel them or coordinate delivery; a check immediately before response is not an atomic guarantee. Already downloaded bytes cannot be revoked. Strict global coordination sacrifices latency/availability; a documented bounded revocation SLA is often more practical. Search/feed/vector cleanup need not complete before confirmation if their serving gates are already safe.

## 15. All partitioning decisions

| Component | Key / routing | Why |
|---|---|---|
| Users / channels | user_id / channel_id | Direct metadata lookup |
| Videos / policy / ACL | video_id | Point lookup and colocated policy transaction |
| Channel video projection | channel_id | Listing |
| Reaction DB and Kafka | video_id + user_id | Distribute viral writes, relationship ordering |
| User activity Kafka | user_id | User features |
| Playback telemetry | session_id | Session processing |
| Policy Kafka | video_id | Policy ordering |
| Comments by ID | comment_id | Direct edit/report |
| Comments listing | video_id + bucket + write shard | Bounded partitions and write scale |
| Replies | parent ID, optional bucket/shard | Thread lookup |
| Watch history | user_id + time bucket | Chronological history |
| Redis counters | counter ID + shard ID | Spread increments |
| Dirty sets | storage bucket | Atomic local dirty marking |
| Counter aggregation | counter ID | Single logical aggregation owner |
| Feed / features | user_id | Personalized reads |
| Search | video_id | Document-local ranking |
| Passages | video ID + language + version + optional bucket | Timestamp retrieval |
| Vector index | passage ID / video-aware routing | Retrieval scope |
| CDN | geography + object identity | Locality and cache reuse |
| Transcode tasks | video ID + generation + representation + range | Parallel retryable work |

Logical partitions are not physical nodes. Adding Redis nodes moves hash slots; adding Kafka consumers reassigns partitions; Vitess resharding moves keyspace ranges. Each layer chooses keys for its access pattern rather than aligning every partition.

## 16. Reliability, monitoring and trade-offs

| Failure | Handling |
|---|---|
| Client upload interruption | Resume multipart; cleanup abandoned sessions |
| Worker crash | Lease expiry, retry range, fence stale attempt |
| Manifest partially written | Immutable generation; publish pointer only after validation |
| CDN cache stampede | Origin shield, coalescing, selective prewarming |
| Region unavailable | GSLB failover; replicated media/metadata; quorum-aware writes |
| Kafka unavailable | Outbox backlog, replay, idempotent consumers |
| Search stale | Runtime authorization; versioned indexing |
| Recommendation model unavailable | Eligible cached/trending fallback |
| Redis lost | Rebuild derived state; rate-limit database fallback |
| Comment projection stale | Reconcile; enforce moderation freshness |
| Authorization unavailable | Fail closed for protected requests |
| Old CDN token | Expiry, version checks and revocation SLA |
| AI source revoked | Reject cached answer/context; regenerate authorized sources |

Monitor upload completion, processing queue age, retry rate, time to first frame, rebuffer ratio, CDN byte/request hit rates, origin bandwidth, per-shard latency and skew, Kafka lag, feature freshness, recommendation latency and satisfaction, search quality, counter reconciliation drift, policy propagation lag, stale-grant rejection and revocation SLA. Avoid logging private transcript text or playback credentials unnecessarily. Apply retention and deletion workflows to canonical objects, projections, caches and backups according to policy.

## 17. Technology stack and interview walkthrough

| Layer | Reference choice |
|---|---|
| Global routing / gateway | Route 53 / Envoy |
| Core metadata | MySQL + Vitess |
| Activity / comments / passages | Cassandra |
| Media / transcripts / offline features | S3 + Parquet |
| CDN | CloudFront / ISP edge caches |
| Transcoding / packaging | FFmpeg, HLS / DASH |
| Scheduling / events | Durable scheduler, RabbitMQ, Kafka |
| Stream processing | Flink |
| Cache / counters | Redis Cluster |
| Search / vectors | Elasticsearch, BM25 / HNSW |
| ML | Spark, PyTorch, Triton inference |
| Analytics | ClickHouse |
| Monitoring | Prometheus + Grafana |

45-minute interview: 5 minutes clarify scope and scale; 8 minutes draw architecture and upload/playback; 8 minutes storage, Vitess and CDN; 8 minutes recommendations/search; 5 minutes comments/counters and AI; 8 minutes authorization and failures; 3 minutes summarize trade-offs. Adjust depth to interviewer focus.

Key follow-ups: Why not send media through API servers? Why video ID rather than uploader ID? How do we list channel videos? How do we parallelize transcode safely? Why not generate every user's feed periodically? Why comments_by_id? How do we hydrate author profiles? How do we map embeddings to timestamps? What if Kafka is down during privacy change? Why does CDN purge not revoke access? What if authorization Redis is stale? What does policy version guarantee and not guarantee?

**Mental model:** S3 stores bytes; CDN delivers bytes; Vitess routes authoritative metadata; scheduler processes media; search/feed/vector indexes select candidates; Cassandra serves query-oriented activity; counters aggregate engagement; authorization decides what may be exposed. Propagation keeps projections fresh, enforcement protects content. Distribute independent work, colocate atomic state, and never confuse a cache hit with permission.

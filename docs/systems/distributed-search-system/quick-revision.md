---
status: draft
title: Distributed Search System — Quick Revision
tags:
  - search
  - indexing
---

# Distributed Search System — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

!!! note "Scope"
    The core is a proposed Lucene-style distributed search engine, not Elasticsearch as a black box. Optional upstream ingestion, Redis and semantic retrieval extend it. Examples and sizing are illustrative.

## 1. Scope and requirements

Design the full-text engine itself: CRUD, keyword/phrase search, filters, ranking, sorting and pagination. Optional extensions: ingestion, semantic search and Redis. Targets: p99 200 ms at 5K QPS, ~1 s refresh, single-copy-loss durability.

## 2. Architecture and technology choices

```mermaid
flowchart TD
    DB[(PostgreSQL document registry)] --> CDC[CDC / transactional outbox]
    WEB[External websites] --> CR[Crawler cluster]
    CR --> B[(S3 original documents)]
    CR --> K[Kafka document events]
    CDC --> K
    K --> I[Indexing workers / embedding model]
    B --> I
    I --> C
    C --> ES[Search data nodes: Lucene-style shards]
    U[Client] --> LB[Load balancer]
    LB --> API[Search API]
    API <--> R[(Redis result cache)]
    API --> C[Search coordinator]
    ES --> C
    M[Cluster manager] -. shard placement .-> ES
    M -. cluster state .-> C
    ES --> S[(S3 index snapshots)]
```

| Component | Selected technology / responsibility |
|---|---|
| Source content | S3 for large documents |
| Document registry | PostgreSQL: ID, version, source location, indexing status |
| Change stream | Kafka, keyed by document ID |
| Search storage and execution | Lucene-style local index engine on NVMe |
| Semantic retrieval | Dense embeddings and HNSW vector index in each shard |
| Cache | Redis, short TTL for popular searches |
| Cluster state | Three Raft managers (proposed) |

Core engine: coordinator, data nodes and managers. PostgreSQL, Kafka, S3 source content, crawler, Redis and embeddings are optional platform extensions. S3 snapshots are part of the core backup design. Use gRPC internally and Prometheus + Alertmanager for monitoring.

## 3. Index and relevance

Example: D1 = `java kafka java`, D2 = `java redis`, D3 = `kafka messaging`.

| Term | Postings (document, frequency, positions) |
|---|---|
| java | D1: 2, [0,2]; D2: 1, [0] |
| kafka | D1: 1, [1]; D3: 1, [0] |
| redis | D2: 1, [1] |
| messaging | D3: 1, [1] |

Postings are normally sorted by internal document ID, not relevance. AND = intersection using two pointers; OR = union; phrase search checks positions. BM25 calculates query-specific scores using term frequency (saturating), inverse document frequency (rare terms matter more) and document length normalization. Title boosts and phrase matches can improve ranking. Store scoring ingredients at indexing time, not every possible query score.

Semantic search embeds document passages and queries using compatible models. Store vectors, passage/document IDs, model version and filter metadata. HNSW navigates a graph to retrieve approximate nearest neighbors. Hybrid search combines keyword and vector candidates using reciprocal rank fusion (RRF) or a reranker, rather than blindly adding incompatible scores.

## 4. Shards and metadata

A shard is a logical subset of documents; a node is a running server instance. A primary and its replicas form a replication group. A node can host multiple shard copies. Each Lucene shard copy contains immutable searchable segments.

```mermaid
flowchart LR
    subgraph A[Node A]
        P0[Shard 0 primary]
        R3[Shard 3 replica]
    end
    subgraph B[Node B]
        P1[Shard 1 primary]
        R0[Shard 0 replica]
    end
    subgraph C[Node C]
        P2[Shard 2 primary]
        R1[Shard 1 replica]
    end
    subgraph D[Node D]
        P3[Shard 3 primary]
        R2[Shard 2 replica]
    end
    P0 -. replication .-> R0
    P1 -. replication .-> R1
    P2 -. replication .-> R2
    P3 -. replication .-> R3
```

| Level | Example | Owner |
|---|---|---|
| Original content | D5 → text in S3 | Document service |
| Application metadata | D5 → version 2, indexed version 1, S3 key | PostgreSQL / indexer |
| Global cluster state | Shard 1 → primary B, replica C | Cluster manager |
| Local index | java → internal IDs, frequencies, positions | Lucene-style engine on data node |
| Runtime state | Top-K heap, scores | Search execution thread |

Document-based partitioning keeps all terms of a document together. Term-based partitioning can require huge posting lists to cross the network and creates hot-term problems. Cassandra can store postings but its own partition hashing can scatter a logical search shard across physical nodes; Lucene colocates search computation and index storage.

## 5. Write path

Initial bulk indexing: MapReduce/Spark reads input splits, tokenizes documents, emits `(shardId, term) → (docId, TF, positions)`, shuffles by shard and groups by term. Reducers construct shard-specific indexes. In Elasticsearch practice, bulk-index documents through supported APIs; arbitrary Lucene files are not directly importable as Elasticsearch shards.

Incremental indexing: source update → outbox/CDC → Kafka → indexer → primary shard → replicas → refresh. Use versioned idempotent updates to reject stale events. Deletes require version protection too. Refresh makes changes searchable; durable commit/translog protects acknowledged writes; merges combine segments and reclaim deleted data.

External crawler: seed URLs → durable URL frontier → fetch → extract links/content → deduplicate → index changed documents. Schedule recrawls adaptively, use ETag/Last-Modified and content hashes, respect robots.txt and per-host rate limits. Owned data should use CDC rather than crawling.

Primary assigns sequence number and primary term, appends and fsyncs translog, replicates to all in-sync copies. Require at least two durable copies before ack. Refresh targets visibility; flush commits segments; merge reclaims deleted docs. Fixed IDs alone are not safe against delayed retries; use versions.

## 6. Read path and Top-K

```mermaid
sequenceDiagram
    participant U as Client
    participant A as Search API
    participant R as Redis
    participant C as Coordinator
    participant S as One copy per shard
    U->>A: Search query, filters, page size
    A->>R: Lookup authorized query key
    alt Cache hit
        R-->>A: Cached candidates
    else Cache miss
        A->>C: Execute query
        C->>S: Scatter query in parallel
        S-->>C: Local Top-K IDs and scores
        C->>C: Merge global Top-K
        C->>S: Fetch winning stored fields
        S-->>C: Result fields
        C-->>A: Results and cursor
        A->>R: Cache eligible results with TTL
    end
    A-->>U: Authorized results
```

Each shard creates a temporary min heap of size K. Score matching documents at runtime; replace the weakest winner when a better candidate appears. Cost O(M log K), heap space O(K). Block-Max WAND can skip blocks whose safe score bound cannot beat the heap threshold. Coordinator merges sorted shard results with a max heap, O(S + K log S) after receiving candidates. Only fetch full fields for global winners.

Local BM25 statistics may differ between shards. Random document distribution helps; global statistics (Elasticsearch `dfs_query_then_fetch`) improve comparability at the cost of an extra round trip. Exact Top-K merging assumes consistent ranking and tie-breaking; approximate vector retrieval or reranking may require overfetching.

## 7. Pagination and caching

Use `search_after` with a point-in-time (PIT) context and a stable tie-breaker. Cursor tracks the **last result returned to the user**, not the last candidate returned by each shard.

Example: shard A sends scores 100, 90, 80; B sends 95, 85, 75; C sends 98, 88, 78. Page 1 = 100, 98, 95. Page 2 uses global cursor 95 and returns 90, 88, 85. Advancing each shard past its last fetched candidate would lose results. Equal scores need a unique tie-breaker. PIT preserves an index view but consumes resources; expire it. Relevance pagination may still rescore documents.

Redis key = hash(query, filters, sort, tenant, permission scope, ranking version, page parameters). Value = bounded ranked IDs/scores or safe response. Example TTL 60 seconds; tune to freshness. Cache popular first pages; avoid sharing PIT-bound tokens across users. Recheck authorization, especially after permission changes. Cache query embeddings by model version and use local filter/page caches. Use request coalescing for hot queries.

## 8. Scaling and failures

| Concern | Response |
|---|---|
| Index too large | More primary shards, planned split/reindex |
| High read QPS | Replicas, cache, more data/coordinator nodes |
| Slow shard | Adaptive replica selection, timeouts, explicit partial-result policy |
| Node failure | Promote eligible replica, rebuild missing copies |
| Indexing lag | Monitor Kafka lag and event-to-search latency; scale consumers |
| Disk pressure | SSD capacity, merge headroom, throttling |
| Lost index | Restore snapshot and replay changes or rebuild from source |



500M × 2 KB = 1 TB source; 1.2 TB primary index / 30 GB = 40 shards; two replicas = 3.6 TB, ~5.15 TB with 70% disk occupancy. 5K QPS × 40 = 200K shard searches/sec. At 2 ms CPU each, 400 busy cores; 800 at 50% target utilization, before extra headroom. Managers publish routing and promote eligible copies using primary terms and fencing. Local checkpoint tracks contiguous operations; global checkpoint is the minimum across in-sync copies. Recover via retained history or segment copy.

## 9. Interview cheat sheet

| Question | Answer |
|---|---|
| Why not Cassandra for postings? | Network reads and custom search logic; Lucene has compressed local postings and optimized scoring. |
| Why document sharding? | Execute complete query locally, transfer only Top-K. |
| Why min heap? | Quickly identify weakest current winner. |
| Why max heap at coordinator? | Merge sorted shard streams by best next candidate. |
| Why immutable segments? | Efficient writes and background merges rather than random posting rewrites. |
| Why PIT? | Stable pagination despite index changes. |
| What to monitor? | p99 latency, shard latency, indexing lag, cache hits, disk/merge pressure, recall and NDCG. |

Interview sequence: clarify scope → estimate scale → draw read/write paths → explain index and sharding → walk through ranking and pagination → discuss failures and trade-offs.

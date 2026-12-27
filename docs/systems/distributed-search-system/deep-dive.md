---
status: draft
title: Distributed Search System — Interview Deep Dive
tags:
  - search
  - indexing
---

# Distributed Search System — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

!!! note "Scope"
    The core is a proposed Lucene-style distributed search engine, not Elasticsearch as a black box. Optional upstream ingestion, Redis and semantic retrieval extend it. Examples and sizing are illustrative.

## 1. Scope and requirements

Build the engine itself: document CRUD, keyword/phrase search, filters, sorting, Top-K and stable pagination. Explain ingestion and semantic search as extensions. Targets: p99 200 ms at 5,000 QPS, near-real-time refresh around 1 s, acknowledged writes survive one copy loss, 99.95% search availability. Clarify corpus, write rate, tenants, permissions, freshness and exact counts. These are goals, not guarantees.

## 2. Capacity estimation

!!! note "Illustrative assumptions"
    Every number below is an assumption chosen to make the arithmetic concrete. Re-derive it from whatever numbers the interviewer gives you.

| Quantity | Assumption | Derivation | Result |
|----------|-----------|------------|--------|
| Documents | 500 M | given | 500 M |
| Avg source size | 2 KB | given | — |
| Raw corpus | | 500 M × 2 KB | **1 TB** |
| On-disk index per copy | 1.2 × raw (inverted index + doc values + compressed `_source`) | 1 TB × 1.2 | **1.2 TB** |
| Primary shards | target ~30 GB per shard | 1.2 TB / 30 GB | **40** |
| Copies | 1 primary + 2 replicas | 40 × 3 | **120 shard copies, 3.6 TB** |
| Disk with headroom | merges need temporary space, so keep disks ≤ 70% full | 3.6 TB / 0.7 | **~5.15 TB** |
| Indexing rate | 2,000 docs/s average, 10,000 peak | × 3 copies | 30,000 index ops/s peak |
| Indexing ingress | | 10,000 × 2 KB × 3 | ~60 MB/s peak, cluster-wide |
| Search rate | 1,500 QPS average, 5,000 peak | × 40 shards | **200,000 shard-queries/s peak** |
| CPU per shard-query | ~2 ms | 200 k × 2 ms | 400 cores busy |
| Cores at 50% target utilisation | | 400 / 0.5 | **800 cores → 25 data nodes × 32 vCPU** |
| Data per data node | | 3.6 TB / 25 | ~144 GB (~5 shard copies) |
| RAM per data node | 128 GB, ~31 GB heap, ~90 GB page cache | | ~60% of local index cached |


The illustrative workload is query-CPU-bound; benchmark and add headroom for indexing, merges and zone failures.

## 3. Architecture and technologies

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

## 4. APIs and metadata

Core APIs: `PUT /indexes/products` (mappings, 40 primaries, 2 replicas), `PUT /indexes/products/docs/{id}`, `DELETE /indexes/products/docs/{id}`, `GET /indexes/products/docs/{id}`, `POST /indexes/products/_bulk`, `POST /indexes/products/_search`, `POST /indexes/products/_pit`. Search accepts query, filters, sort, size and cursor. Use a sortable unique ID field, not Elasticsearch `_id` directly. Return hits, scores, next cursor and explicit partial-result status.

### Application metadata (PostgreSQL)

```sql
CREATE TABLE documents (
    document_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    source_key TEXT NOT NULL,
    content_hash BYTEA,
    version BIGINT NOT NULL,
    indexed_version BIGINT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX documents_tenant_idx ON documents(tenant_id, document_id);
CREATE TABLE outbox (
    event_id UUID PRIMARY KEY,
    document_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
```

Example: D101 → `docs/D101/v3`, version 3, indexed version 2. The document service owns the registry; the indexer updates indexing progress conditionally. Write registry and outbox in one transaction after source content is durably uploaded. Clean orphaned uploads separately. Kafka events can be replayed; use stable IDs and monotonic versions. Keep deletion/version markers long enough to prevent stale events resurrecting documents.

### Cluster metadata

| Logical shard | Primary node | Replica node |
|---|---|---|
| S0 | A | B |
| S1 | B | C |
| S2 | C | D |
| S3 | D | A |

Cluster manager owns index mappings, analyzer settings, shard count, placement, node membership and allocation state. Coordinators route using published cluster state. Shard identity remains stable during relocation; a node can host several shard copies. Primary and replicas are copies of one logical shard, not separate logical partitions.

### Local metadata and index data

Node B hosts S1 primary and S0 replica. Each shard copy has Lucene-style segments, term dictionaries, postings, positions, norms, stored fields, live-document information and optionally vector indexes. Segment metadata and translog are maintained locally. The cluster manager does not know individual posting file offsets.

Example for a body field in a segment: `kafka → posting offset 1200, DF 2`; postings `(internal ID 7, TF 1, positions [0])`, `(internal ID 12, TF 2, positions [1,5])`. Stored fields map internal ID 7 to external D101 and title. Offsets are conceptual; internal IDs can change during merges. Norms store compact length-normalization information.

| Persistent | Temporary |
|---|---|
| Original content, registry, cluster state | Query-specific scores |
| Postings, term statistics, norms, vectors | Local Top-K and merge heaps |
| Segment files and snapshots | Redis cache, cursor, PIT context |

### Local shard files

```text
/data/indexes/ix-5d1c/36/
├── state.json                 # allocation_id a-71, primary_term 4
├── translog/
│   ├── translog-212.log       # ops since last flush: (term, seq_no, op, id, source)
│   └── translog.ckp           # last fsynced offset, local checkpoint
└── index/
    ├── commit-58.json         # list of segments in the last durable commit
    ├── seg_a3.terms           # FST term dictionary -> postings offsets
    ├── seg_a3.postings        # doc IDs, term freqs, positions (compressed)
    ├── seg_a3.docvalues       # columnar values for sort/aggregations
    ├── seg_a3.points          # BKD tree for numeric/date ranges
    ├── seg_a3.stored          # compressed _source blocks
    └── seg_a3.live            # bitset of non-deleted docs
```

**Translog record:**

```json
{ "primary_term": 4, "seq_no": 90215, "op": "index", "_id": "p-1001", "source": { "title": "Red running shoes", "brand": "acme", "price": 79.0 } }
```

## 5. Index structures and multi-word queries

An inverted index maps a term to a sorted posting list. A posting contains internal document ID, term frequency and optionally positions/offsets. A dictionary locates posting data, often using compact FST-based term indexes in Lucene. Stored fields provide result content; doc values are column-oriented for sorting and aggregation; BKD trees support numeric/range/spatial queries.

For `java kafka`, AND intersects the two sorted lists, OR unions them. Exact phrase matching checks consecutive token positions in the same field. Index and query analyzers must be compatible; stemming, synonyms and stop-word policies affect matching.

```javascript
function intersect(a, b) {
  let i = 0, j = 0;
  const result = [];
  while (i < a.length && j < b.length) {
    if (a[i] === b[j]) { result.push(a[i]); i++; j++; }
    else if (a[i] < b[j]) i++;
    else j++;
  }
  return result;
}
```

Time O(m+n). Start with selective terms for multi-term intersections; skip structures can jump to target IDs rather than scanning all postings. Delta encoding turns `[1000,1003,1005,1010]` into `[1000,3,2,5]`, allowing compact block encoding. SSD stores index files; RAM holds indexing buffers and hot structures; OS page cache serves hot file blocks. Do not allocate all memory to JVM heap.

## 6. Runtime relevance scoring

BM25 is a lexical ranking baseline. Rare terms carry more information, repeated occurrences have diminishing returns, and document length normalization reduces the advantage of long documents.

For a term t and document d:

```text
IDF(t) = ln(1 + (N - DF(t) + 0.5)/(DF(t) + 0.5))
termScore = IDF(t) * TF*(k1+1) / (TF + k1*(1-b+b*DL/avgDL))
score = sum of matching query term scores
```

N = document count, DF = documents containing term, DL = document length. Use k1=1.2, b=0.75 for the worked example. Real Lucene scores may differ due to implementation details such as encoded norms and scoring conventions. Field boosts, phrase proximity, freshness and popularity can supplement lexical ranking.

We precompute frequencies, positions and collection statistics, not final query scores. Runtime arithmetic is cheap relative to reading and decoding huge postings. Block-Max WAND uses safe upper bounds on possible scores to skip noncompetitive blocks. Exact hit counts or aggregations may require more exhaustive traversal.

## 7. Batch indexing: four nodes and ten documents

Assume four map workers A–D and four logical output shards. Use numeric ID modulo 4 only for illustration; production routing uses a suitable hash. Ignore replication and advanced analyzers during the example.

| ID | Text | Map worker | Final shard |
|---|---|---|---|
| D1 | java kafka java | A | 1 |
| D2 | java redis | A | 2 |
| D3 | kafka messaging | A | 3 |
| D4 | redis cache | B | 0 |
| D5 | java kafka messaging | B | 1 |
| D6 | redis distributed cache | B | 2 |
| D7 | kafka distributed systems | C | 3 |
| D8 | java programming | C | 0 |
| D9 | kafka kafka java | D | 1 |
| D10 | distributed systems | D | 2 |

Input splits are assigned by the scheduler based on availability and locality; they need not match final shard ownership. Map workers emit one record per distinct term per document, with frequency and positions. For D1:

```text
(1, java)  -> (D1, 2, [0,2])
(1, kafka) -> (D1, 1, [1])
```

Also emit document length and stored fields to the same shard. Shuffle partitions by shard ID and sorts/groups by term, then document ID. Reducers aggregate postings and statistics.

```mermaid
flowchart TD
    A[Map A: D1 D2 D3] --> R1[Reduce 1]
    A --> R2[Reduce 2]
    A --> R3[Reduce 3]
    B[Map B: D4 D5 D6] --> R0[Reduce 0]
    B --> R1
    B --> R2
    C[Map C: D7 D8] --> R0
    C --> R3
    D[Map D: D9 D10] --> R1
    D --> R2
    R0 --> S0[Shard 0: D4 D8]
    R1 --> S1[Shard 1: D1 D5 D9]
    R2 --> S2[Shard 2: D2 D6 D10]
    R3 --> S3[Shard 3: D3 D7]
```

Final postings (D1:2 means TF=2):

| Shard | Term → postings |
|---|---|
| 0 | cache → D4:1; java → D8:1; programming → D8:1; redis → D4:1 |
| 1 | java → D1:2,D5:1,D9:1; kafka → D1:1,D5:1,D9:2; messaging → D5:1 |
| 2 | cache → D6:1; distributed → D6:1,D10:1; java → D2:1; redis → D2:1,D6:1; systems → D10:1 |
| 3 | distributed → D7:1; kafka → D3:1,D7:1; messaging → D3:1; systems → D7:1 |

For a custom engine, reducers may produce versioned index segments stored in S3 and deployed to search nodes. Publish a complete generation atomically. For actual Elasticsearch, use supported bulk indexing and snapshot/restore APIs; arbitrary reducer-produced Lucene files are not valid Elasticsearch snapshots. MapReduce is optional, not part of every indexing pipeline.

### Worked search: java AND kafka

Only shard 1 has matches D1, D5, D9. Global N=10, both terms have DF=5, total length=25, avgDL=2.5. All three matching documents have length 3. Using the stated BM25 formula:

| Doc | Java TF | Kafka TF | Approximate score |
|---|---:|---:|---:|
| D1 | 2 | 1 | 1.54 |
| D9 | 1 | 2 | 1.54 |
| D5 | 1 | 1 | 1.28 |

Break ties by stable external ID. Scores use global statistics for clarity.

## 8. Partitioning and Cassandra alternative

Term sharding routes each word to a shard but requires distributed posting intersection and can create hot terms. Document sharding stores every term for a document together, enabling local ranking and bounded candidate transfer. Search all relevant logical shards, not all physical copies. Tenant routing can reduce fan-out but large tenants may require multiple buckets.

A custom Cassandra-backed index is possible:

```sql
CREATE TABLE postings_by_term (
    index_id text, shard_id int, term text, document_id bigint,
    term_frequency int, positions list<int>,
    PRIMARY KEY ((index_id, shard_id, term), document_id)
);
CREATE TABLE term_stats (
    index_id text, shard_id int, term text,
    document_frequency bigint, total_term_frequency bigint,
    PRIMARY KEY ((index_id, shard_id, term))
);
CREATE TABLE document_stats (
    index_id text, shard_id int, document_id bigint, document_length int,
    PRIMARY KEY ((index_id, shard_id, document_id))
);
CREATE TABLE shard_stats (
    index_id text, shard_id int, document_count bigint, total_document_length bigint,
    PRIMARY KEY ((index_id, shard_id))
);
```

```sql
SELECT document_id, term_frequency, positions FROM postings_by_term
WHERE index_id='docs' AND shard_id=1 AND term='java';
```

Cassandra hashes the complete composite partition key, so `(docs,1,java)` and `(docs,1,kafka)` can reside on different physical nodes. Search workers fetch both lists, intersect, read statistics and score. Cassandra replicas are peers, not Elasticsearch-style primary/replica groups. Large posting partitions need bounded document-ID blocks and a block directory. Updates require coordinated index generations or other consistency mechanisms. Avoid one network lookup per scored document; batch or colocate stats with postings where practical.

This alternative is educational. Lucene is preferred because it colocates computation and storage and already implements compressed postings, skip structures, scoring, phrase search and pruning.

Two-level routing: fixed `hash(docId) % N` selects a logical shard; a movable cluster directory selects its physical copies. Changing N requires planned split or reindex; adding nodes does not change N.

## 9. Core write path and segment lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant Co as Coordinator
    participant P as data-07 S36 primary
    participant R1 as data-12 S36 replica
    participant R2 as data-19 S36 replica
    participant M as Cluster manager

    C->>Co: PUT products/docs/p-1001
    Co->>Co: alias to products-v3, route p-1001 to shard 36 (illustrative)
    Co->>P: index op, shard 36
    P->>P: lock p-1001, assign term 4 seq 90215
    P->>P: add to indexing buffer, append translog, fsync
    par replicate to in-sync copies
        P->>R1: op term 4 seq 90215
        R1->>R1: apply, append translog, fsync
        R1-->>P: ack, local checkpoint 90215
    and
        P->>R2: op term 4 seq 90215
        R2->>R2: apply, append translog, fsync
        R2-->>P: ack, local checkpoint 90215
    end
    P-->>Co: success, 3 of 3 copies
    Co-->>C: 201 created, seq 90215
    Note over P,R2: Search visibility follows refresh (target 1 s).
    Note over P,M: If R2 had failed, P asks M to remove a-73 from the in-sync set before acking.
```


The normal path above shows three healthy copies. In degraded mode the minimum durable-copy rule still applies. A translog is a per-copy WAL; fsync protects acknowledged operations. Refresh opens a searchable reader, flush commits durable segments and advances log retention, merge rewrites segments and removes deleted documents. After a crash replay operations after the last durable commit. Retain history needed for recovery. Bulk writes amortize RPC and fsync; report per-item failures.

## 10. Incremental indexing and crawling extensions

```mermaid
sequenceDiagram
    participant D as Document service
    participant P as PostgreSQL / outbox
    participant K as Kafka
    participant I as Indexer
    participant S as Primary shard
    participant R as Replica
    D->>P: Commit version and outbox
    P-->>D: Success
    P->>K: CDC publishes event
    K->>I: Consume by document ID
    I->>S: Versioned upsert / delete
    S->>R: Replicate operation
    R-->>S: Acknowledge
    S-->>I: Write acknowledged
    I->>K: Commit consumer offset
    Note over S,R: Refresh makes update searchable
```

Kafka topic `document-changes`, key `documentId`, event fields `eventId`, `documentId`, `version`, `operation`, `sourceKey`. At-least-once processing is acceptable with idempotent version checks at the destination. Commit offsets after successful indexing; retries use backoff and a monitored dead-letter workflow for poison events. Preserve ordering or reject stale versions atomically. Acknowledgment and search visibility are separate; replica/durability settings determine the precise write guarantee.

Lucene buffers new documents, creates immutable segments, and opens refreshed readers. Updates logically delete the old internal document and add a new one. Background merges reclaim deleted records and reduce segment count. Refresh is visibility, flush/commit is durable index state and translog lifecycle, merge is storage maintenance. Retain old segments while active readers/PITs need them.

For external content, seed URLs and sitemaps populate a durable URL frontier. Fetch pages, extract content and links, normalize URLs and deduplicate. Registry stores canonical URL/hash, host, content hash, ETag, Last-Modified, last/next crawl times, priority and status. Use a priority queue ordered by next eligible crawl time and importance; partition scheduling by host to enforce politeness. Bloom filters are optional accelerators, not authoritative deduplication. Use conditional HTTP requests and content hashes to detect changes. Recrawl news in minutes and static pages in days/weeks as illustrative policy; adapt based on observed changes, errors and budgets. Respect robots.txt. Handle permanent removals with deletion events; distinguish transient failures from removals. Owned application data should use CDC/outbox instead of polling.

## 11. Distributed read path and Top-K

```mermaid
sequenceDiagram
    participant A as Search API
    participant C as Coordinator
    participant S1 as Shard 1 copy
    participant S2 as Shard 2 copy
    A->>C: Query and K
    par Scatter
        C->>S1: Search locally
        S1-->>C: Top-K IDs and scores
    and
        C->>S2: Search locally
        S2-->>C: Top-K IDs and scores
    end
    C->>C: K-way merge
    C->>S1: Fetch winning fields if needed
    C->>S2: Fetch winning fields if needed
    C-->>A: Ranked results and cursor
```

Every logical shard executes the complete query on one eligible copy. A node may execute several shard searches using shared CPU and thread pools. Each shard uses a temporary min heap of size K (or equivalent collector). For scores 4,9,6,2,12,8,15,3,11,7 and K=3, after 4,9,6 the weakest is 4; reject 2; replace 4 with 12; replace 6 with 8; replace 8 with 15; reject 3; replace 9 with 11; reject 7. Final winners 15,12,11.

```javascript
// MinHeap is an abstract priority queue ordered by score and tie-breaker.
function collectTopK(candidates, k, score, compare) {
  const heap = new MinHeap(compare);
  for (const doc of candidates) {
    const hit = { id: doc.id, score: score(doc) };
    if (heap.size() < k) heap.push(hit);
    else if (compare(hit, heap.peek()) > 0) {
      heap.pop(); heap.push(hit);
    }
  }
  return heap.toArray().sort((a,b) => compare(b,a));
}
```

Assume K>0 and comparator defines a consistent total order. O(M log K) time and O(K) heap memory. The heap is per query, not persistent. Once full, its weakest score provides a competitive threshold for pruning. If a block cannot beat the threshold, skip it when the query permits.

Coordinator merges sorted lists using a max heap containing one head per shard. Pop the best head, append it, push the next from that shard. O(S + K log S) with heapify, O(S) merge heap space excluding received lists. Local Top-K suffices for exact global Top-K under the same total ordering: a candidate ranked K+1 locally already has K better candidates globally. Query-then-fetch avoids transferring full content for losing candidates.

BM25 shard-local statistics can distort scores: with 1,000 documents per shard and Kafka DF=500 vs DF=10, the same term has different IDF. Random distribution and large shards help. Elasticsearch `dfs_query_then_fetch` collects global term statistics before scoring, adding a round trip. For custom reranking, use larger candidate pools and evaluate recall.

## 12. Pagination

| Shard | Local ranked candidates |
|---|---|
| A | A1:100, A2:90, A3:80 |
| B | B1:95, B2:85, B3:75 |
| C | C1:98, C2:88, C3:78 |

Page size 3. Page 1 = A1,C1,B1. The coordinator discards six candidates from this response, not from the index. Advancing each shard cursor to A3/B3/C3 loses unseen documents. Instead send global cursor `(95,B1)` to every shard. Page 2 = A2,C2,B2. For score descending and ID ascending, eligibility is `score < lastScore OR (score == lastScore AND id > lastId)`.

```json
{"queryHash":"abc123","lastScore":95,"lastId":"B1","pitId":"PIT101","expiresAt":1796000000}
```

This is a conceptual signed API token. Actual Elasticsearch uses returned sort values with `search_after`, a PIT ID and a tie-breaker such as `_shard_doc` within the PIT. Use the latest returned PIT ID and unchanged query/sort. Bind tokens to authorization and query scope; expire and close PITs. PIT retains index readers/segments, not a full copy of the corpus. Without a stable view, new documents or changed statistics can shift ranking and cause omissions/duplicates.

Relevance scores are computed at runtime, so search_after does not guarantee an indexed seek or eliminate rescoring. It bounds collection and transfer compared with deep offset pagination (100 shards × 10,000 candidates = 1M candidates for offset 9,990, size 10). An alternative is stateful buffered K-way merge: retain unconsumed candidates and per-shard fetched cursors in Redis, refill each non-exhausted shard before selecting winners. This saves some repeated work but costs memory and lifecycle management. Approximate hybrid pagination may need a bounded materialized candidate set for stable results.

## 13. Caching

Use cache-aside for popular first-page queries. Key includes normalized query, filters, sort, tenant, authorization scope/version, ranking/model version and page parameters. Value is bounded ranked IDs/scores or a safe response; example TTL 60 seconds with jitter. Recheck current permissions and avoid sharing user-specific PIT tokens. A new document can change a result it was never previously part of, so precise invalidation is difficult. TTL, targeted invalidation and generation keys are options; TTL alone is not sufficient for access revocation. Cache IDs and fetch fresh fields when needed, recognizing that membership/ranking can remain stale.

Other caches: query embeddings keyed by model version, reusable filter bitsets, OS page cache for posting blocks, document field cache. Coalesce simultaneous misses for hot queries. At 5K QPS, 70% hit rate and 40 shards, backend shard traffic falls from 200K to 60K/sec under the assumption hits bypass search entirely.

Internal filter caches use segment identity and apply current live-doc masks; request caches include reader generation. Neither requires TTL for correctness when versioned correctly. Doc values support sorting and aggregations; cached exact hit counts may require exhaustive traversal.

## 14. Replication, cluster management and consistency

Each shard has one primary and two replicas in the reference sizing (the four-node teaching diagram uses one replica). Acknowledgment requires durable application on all currently in-sync copies, with at least two durable copies required at acknowledgment to preserve the single-copy-loss objective. A failed replica may be removed only by committed manager state; if fewer than two copies remain, reject or delay writes. Reads can continue on eligible copies.

| Metadata | Meaning |
|---|---|
| Allocation ID | Identity of a specific shard copy |
| Primary term | Monotonically increasing primary generation; fences old writers |
| Sequence number | Per-shard operation order |
| Local checkpoint | Highest contiguous applied sequence on a copy |
| Global checkpoint | Minimum contiguous applied sequence across in-sync copies |

Example: primary and replica B have applied through 105; replica C has 101–103 and 105 but lacks 104. Global checkpoint is 103. On promotion, reconcile operations above the safe checkpoint, retaining acknowledged writes. Recover lagging copies using retained history or copy segments and replay the tail.

Three managers use Raft in this proposed design (not a claim that Elasticsearch implements Raft). Nodes join through seed addresses; managers publish versioned routing state. A coordinator caches `index → shard → copies`. On stale routing, refresh state and retry safely. Shard lifecycle: unassigned → initializing → started → relocating → started. Move copies, not individual keys, when adding nodes. Keep copies in distinct failure domains where possible.

Fencing requires more than election: before a new primary serves writes, commit its epoch and in-sync membership, establish the epoch on eligible replicas, and ensure an isolated old primary cannot obtain a valid acknowledgment. Use a quorum-backed write authorization/epoch barrier in the proposed protocol; if it cannot be validated, fail closed for writes. Reads on stale state may be allowed only under an explicit consistency policy. This is a design invariant, not a complete consensus protocol.

Use conditional writes (`if_seq_no`, `if_primary_term`) for lost-update protection. Fixed IDs alone do not prevent delayed retries from overwriting newer versions; use monotonic source versions or durable operation deduplication. Retain delete versions for the maximum replay horizon. A real-time GET routes to the current primary for the latest acknowledged version and can use a version map/translog or refresh as needed. Search is near-real-time; a one-second refresh is a target, not a strict bound.

## 15. Scaling and failure recovery

The four-node example in section 7 is a teaching topology, not the 40-shard production sizing. Place replicas in independent failure domains. Cluster management publishes allocation state and coordinates primary promotion. If A fails, eligible S0 replica on B can become primary; S3 loses its replica. Rebuild missing copies and rebalance when capacity permits. Adding nodes can relocate existing shards without changing logical shard count; increasing primary shard count may require split or reindex. Coordinators select one healthy copy per logical shard; stale copies may need freshness-aware routing.

| Failure / bottleneck | Mitigation |
|---|---|
| Slow shard dominates tail latency | Adaptive replica selection, deadlines, bounded retries, explicit partial results |
| Kafka/indexer outage | Durable events, replay, idempotent versions, lag alerts |
| Lost data node | Replica promotion and recovery |
| Entire index lost | Restore snapshots and replay source changes or rebuild |
| Hot tenant/query | Routing buckets, replicas, cache, admission control |
| Merge backlog/disk full | Disk headroom, throttle ingestion, tune refresh and merge policy |
| Coordinator overload | Scale coordinators, limit fan-out/page sizes and concurrent queries |
| Mapping/model change | Build new index, catch up changes, switch alias atomically |

Avoid claiming a particular replication factor alone guarantees availability; correlated failures, quorum/cluster state, write acknowledgment policy and recovery capacity matter.

Use disk watermarks and throttled relocation; retain snapshots in S3. If manager quorum is lost, do not promote or change allocation; writes requiring fresh fencing authorization fail closed. Restore from snapshots and replay upstream changes if all copies are lost.

## 16. Semantic and hybrid search extension

An embedding model maps text into a high-dimensional vector. Similar meanings tend to have nearby vectors. Query `fix my vehicle` can retrieve `automobile maintenance` despite limited keyword overlap. Split long documents into passages to avoid diluting topics.

```json
{"documentId":"D101","chunkId":"D101-3","version":3,"modelVersion":"model-v1","embedding":[0.82,0.15,-0.43,0.67],"tenantId":"T1","text":"Automobile maintenance guide"}
```

The four-dimensional vector is illustrative. Store real dense vectors, chunk IDs, source references, model version and authorization/filter fields. Query embeddings must use a compatible model. Cosine similarity = dot product divided by both vector norms. Exact flat search compares all vectors; HNSW traverses a multilayer neighbor graph, trading recall for speed. IVF partitions vectors into clusters; quantization reduces storage. Ten million 768-dimensional float32 vectors require 30.72 GB raw, excluding graph, metadata and replicas.

```mermaid
flowchart TD
    Q[Query] --> L[BM25 lexical retrieval]
    Q --> E[Query embedding]
    E --> V[HNSW vector retrieval]
    L --> F[Rank fusion / deduplication]
    V --> F
    F --> RR[Optional reranker]
    RR --> O[Top results]
```

Use RRF: sum `1/(c + rank)` across retrieval lists, with c tuned empirically. Apply access filters during retrieval and validate before returning results. Overfetch candidates for approximate retrieval and reranking; exact global Top-K proof does not automatically apply to a different final ranking model. Model migrations require versioned embeddings and reindexing or dual indexes.

## 17. Monitoring and interview trade-offs

Monitor search QPS, p95/p99 latency, per-shard latency, fan-out, errors, timeouts, partial results, CPU, heap/GC, disk and page cache, segment counts, merge backlog, indexing lag, Kafka consumer lag, unavailable shards, cache hits and crawler frontier age. Measure search quality using precision@K, recall@K, NDCG@K, MRR and zero-result rate; clicks are biased by position and presentation.

| Interview question | Answer |
|---|---|
| Why not precompute ranking? | Query combinations and corpus statistics change; precompute ingredients and safe bounds. |
| Why not term sharding? | Large distributed posting transfers and hot terms; document sharding keeps scoring local. |
| Why not use Cassandra for everything? | It stores records well, but specialized local search structures avoid network-heavy scoring. |
| Why a heap for every query? | Query-specific Top-K selection bounds memory and enables pruning. |
| How do we avoid losing pagination candidates? | Global consumed cursor or retained buffers, with stable ordering. |
| How do updates become searchable? | Incremental versioned indexing, refresh, immutable segments and merges. |
| How do we support synonyms? | Analyzer synonym expansion or semantic retrieval; hybrid ranking combines strengths. |
| How do we scale reads vs writes? | Replicas/cache for reads; primary shard distribution, batching and indexing resources for writes. |

Track checkpoint lag, translog size, refresh latency, cluster-state publication, snapshot age and rejected writes. For top-N aggregations, local top-N terms may miss global winners; overfetch and report approximation/error bounds.

## 18. 45-minute interview walkthrough

| Minutes | Discussion |
|---|---|
| 0–5 | Clarify scope, freshness, authorization, query types |
| 5–9 | Estimate corpus, storage, QPS and fan-out |
| 9–17 | Draw architecture, APIs, source and metadata ownership |
| 17–25 | Explain inverted index, document sharding, incremental indexing |
| 25–33 | Walk through BM25, local heap, scatter-gather and fetch |
| 33–39 | Explain pagination, caching and semantic search |
| 39–45 | Failures, scaling, consistency and trade-offs |

The main insight: **move search computation to the index rather than moving millions of posting records to a remote search worker.** Persist the ingredients for ranking, compute only competitive candidates at query time, and transfer bounded results between shards.

## References


- Elastic — [Reading and writing documents (replication model)](https://www.elastic.co/docs/deploy-manage/distributed-architecture/reading-and-writing-documents)
- Elastic — [Discovery and cluster formation](https://www.elastic.co/docs/deploy-manage/distributed-architecture/discovery-cluster-formation)
- Elastic — [Shard allocation, relocation and recovery](https://www.elastic.co/docs/deploy-manage/distributed-architecture/shard-allocation-relocation-recovery)
- Elastic — [Size your shards](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards)
- Elastic — [Near real-time search](https://www.elastic.co/guide/en/elasticsearch/reference/current/near-real-time.html)
- Elastic — [Paginate search results](https://www.elastic.co/guide/en/elasticsearch/reference/current/paginate-search-results.html)
- [Apache Lucene](https://lucene.apache.org/core/) — segment-based index library that Elasticsearch and OpenSearch build on
- Ongaro and Ousterhout — [In Search of an Understandable Consensus Algorithm (Raft)](https://raft.github.io/raft.pdf)
- Robertson and Zaragoza — *The Probabilistic Relevance Framework: BM25 and Beyond* (2009)

- [Apache Cassandra](https://cassandra.apache.org/doc/latest/)
- [Apache Kafka](https://kafka.apache.org/documentation/)

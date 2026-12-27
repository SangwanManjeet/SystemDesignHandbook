---
status: draft
title: Distributed Web Crawler — Interview Deep Dive
tags:
  - crawler
  - scheduling
  - politeness
  - deduplication
---

# Distributed Web Crawler — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

This is a proposed interview architecture, not a description of a proprietary search engine. All capacities, TTLs and policies are assumptions to validate.

## 1. Requirements

Discover URLs from seeds, sitemaps, submissions and links; fetch public pages politely; extract content and metadata; detect duplicate URLs and documents; filter spam; maintain searchable documents and freshness. Nonfunctional requirements: horizontal scale, bounded memory, recovery, host fairness, eventual search consistency and safe fetching. Search and crawl workloads scale independently.

## 2. Capacity

| Metric | Assumption / calculation |
|---|---|
| Corpus | 5 billion URLs |
| Sequential fetch at 60 ms | 300M seconds = 9.5 years |
| Target | 50K fetches/s |
| Ideal full pass | 100K seconds = 27.8 hours |
| Mean fetch duration | 500 ms |
| Concurrent requests (Little's Law) | 25K |
| Workers at 100 async requests each | 250 theoretical; provision 500 |
| Compressed response | 100 KB |
| Ingress | 5 GB/s, 432 TB/day |
| Single corpus snapshot | 500 TB |
| Five-minute lookahead | 15M tasks at steady state |

Actual throughput is the minimum of host capacity, fetchers, bandwidth, frontier and downstream processing. 500K hosts with five-second spacing, concurrency one and 60% utilization yield about 60K fetches/s if requests are shorter than the spacing. Adding workers cannot overcome host limits.

## 3. Architecture

```mermaid
flowchart TD
 A[Seeds, sitemaps, links] --> B[Discovery and normalization]
 B --> C[Durable registration and schedule events]
 C --> D[Cassandra registry]
 C --> E[Cassandra schedule]
 E --> F[Loaders]
 F --> G[Redis due-time sets]
 G --> H[Due URL promoters]
 H --> I[Host priority queues and eligibility index]
 I --> J[Dispatchers and leases]
 J --> K[Kafka ready tasks]
 K --> L[Async fetchers and execution permits]
 L --> M[Completion handler]
 M --> I
 M --> N[Result processor]
 N --> C
 L --> O[Extract content and links]
 O --> B
 O --> P[Dedup and quality classifier]
 P --> Q[S3 corpus and Cassandra metadata]
 Q --> R[Kafka document updates]
 R --> S[Elasticsearch]
 T[Search service] --> S
```

## 4. URL discovery and registry

Seeds are starting points, not the entire corpus. Normalize hostname case, default ports, fragments and known tracking parameters conservatively; preserve meaningful query parameters and case-sensitive paths. Resolve relative links. Hash normalized URL with SHA-256; Cassandra's partitioner independently hashes the partition key to locate replicas.

```javascript
import { createHash } from 'node:crypto';
const urlId = normalized => createHash('sha256').update(normalized).digest('hex');
```

```sql
CREATE TABLE url_registry (
 url_id text PRIMARY KEY, normalized_url text, host_id text,
 priority int, crawl_interval_seconds bigint, next_crawl_at timestamp,
 last_crawled_at timestamp, schedule_version bigint, document_id text,
 content_hash text, etag text, last_modified text, failure_count int,
 status text
);
```

Bloom filter: definitely absent means attempt idempotent registration; possibly present means confirm in Cassandra. At 5B entries and 1% false positives, theoretical bit array is about 6 GB, seven hash functions. Shard by URL hash. A stale distributed filter is not authoritative. Conditional insertion or serialized per-URL event processing avoids duplicate initial schedules; ordinary upserts must not reset existing crawl state.

## 5. Durable crawl schedule: partition vs clustering keys

```sql
CREATE TABLE crawl_schedule (
 frontier_shard int, time_bucket timestamp, next_crawl_at timestamp,
 url_id text, schedule_version bigint, host_id text, priority int,
 PRIMARY KEY ((frontier_shard,time_bucket),next_crawl_at,url_id,schedule_version)
) WITH CLUSTERING ORDER BY (next_crawl_at ASC);
```

Only `(frontier_shard,time_bucket)` determines the Cassandra partition. Remaining fields identify and sort rows. A logical frontier shard is application ownership, not a physical Cassandra node.

```javascript
const bucket = ms => Math.floor(ms / 300000) * 300000;
// frontierShard = stableHash(hostname) % 1024;
```

| Host | Frontier | URL | Due | Bucket |
|---|---|---|---|---|
| news.com | F0 | U1 | 10:00 | 10:00 |
| news.com | F0 | U2 | 10:01 | 10:00 |
| news.com | F0 | U3 | 10:11 | 10:10 |
| blog.com | F1 | U4 | 10:02 | 10:00 |
| shop.com | F2 | U5 | 10:30 | 10:30 |

U1 and U2 share a partition; U3 does not, despite the same host. Loader F0 queries its known partition keys, not every URL.

```sql
SELECT * FROM crawl_schedule WHERE frontier_shard=0
 AND time_bucket='2026-12-12T10:00:00Z'
 AND next_crawl_at >= '2026-12-12T10:03:00Z'
 AND next_crawl_at < '2026-12-12T10:05:00Z';
```

At 10:03 the next five minutes span 10:00 and 10:05 buckets. Query both. Also recover overdue buckets using durable checkpoints; never advance a checkpoint past work that is not durably recoverable. Late inserts into previously loaded buckets need a scheduling event or overlapping rereads.

### Who writes the schedule?

Discovery creates initial URL state and schedule intent. Result processor computes next due time after completion or failure. Scheduling consumer materializes registry and schedule from durable events keyed by URL ID, with deterministic versions and replay. For example U1 v1 due 10:00, completion 10:00:01, interval 5 min => v2 due 10:05:01. Old v1 rows are obsolete. Validate against current state; delete or expire only after recovery is assured. Cassandra cross-partition writes are not general ACID transactions; use durable events, idempotent projections and reconciliation. A durable event must exist before acknowledging discovery/completion; do not rely on an unprotected DB-then-Kafka dual write.

## 6. Frontier ownership and Redis structures

Host hash selects a stable logical frontier shard, so all URLs of one host share a coordinator. Domain/IP limits may require additional shared coordination. Use etcd or equivalent for ownership epochs; changing shard count requires controlled migration. Redis hash tags co-locate related keys; physical Redis placement is independent.

| Key | Type | Member/fields | Score |
|---|---|---|---|
| crawl:due:{F0} | ZSET | URL ID + schedule version | Due time |
| crawl:ready:{F0}:news.com | ZSET | URL ID + version | Priority |
| crawl:hosts:{F0} | ZSET | Host | Next eligible dispatch time |
| crawl:hoststate:{F0}:news.com | HASH | Policy, next HTTP start, backoff, dispatch and execution counters | — |
| crawl:inflight:{F0} | ZSET | Attempt ID | Lease expiry |
| crawl:taskmeta:{F0} | HASH | Task ID to URL/host/version/token metadata | — |

The loader inserts upcoming tasks into due sets. The promoter moves only due tasks into host priority queues, atomically where possible, and registers hosts with pending work. It must preserve existing cooldown and avoid reintroducing reserved/completed task versions. One host member in eligibility set; ZADD updates its score. Remove empty or concurrency-blocked hosts and reinsert when work/capacity becomes available. Keep rate state even when the ready queue is empty.

## 7. Front queues vs back queues

Classical front queues group by high/medium/low priority; back queues group by host for politeness. Our simplified design uses one priority ZSET per host, eliminating explicit front queues. Example news.com has U1=100,U2=95,U3=90,U4=60,U5=50,U6=20. `ZREVRANGE key 0 0` returns one highest-priority member; `ZPOPMAX key 1` removes one. Never drain all high-priority URLs at once.

Global priority is not automatically enforced by per-host queues. Baseline: earliest eligible host first, highest priority within host. Prevent starvation with aging. For linear aging with common slope a, rank by basePriority - a*enqueueTime (common current-time term cancels), or periodically update scores. Optional weighted scheduling allocates 6 high, 3 medium, 1 low per ten eligible dispatches; requires class-aware candidate selection and work-conserving fallback. This is execution capacity, not bytes of bandwidth.

## 8. Politeness: worked example

All six news URLs are due at 10:00; one-second minimum start interval, maximum concurrency one. Assume immediate Kafka delivery and 500 ms requests.

| Time | Eligibility action | Selected | Remaining |
|---|---|---|---|
| 0s | news eligible; reserve and block | U1 | 5 |
| 0.1s | no eligible news entry | none | 5 |
| 0.5s | completion reinserts news with score 1s | none | 5 |
| 1s | news eligible | U2 | 4 |
| 2s | news eligible | U3 | 3 |
| 3s | news eligible | U4 | 2 |
| 4s | news eligible | U5 | 1 |
| 5s | reserve last URL; remove empty host | U6 | 0 |

If U1 takes five seconds, U2 waits until completion even though the time spacing is satisfied at one second. Other hosts continue. If server returns 429 with Retry-After 60, advance backoff and eligibility accordingly. Do not precompute future timestamps for every URL.

## 9. Dispatcher algorithm and atomicity

Dispatcher owns a group of frontier IDs. Query `ZRANGEBYSCORE crawl:hosts:{F0} -inf now LIMIT 0 100`. Returned hostnames construct ready and state keys. Pipeline per-host reservation scripts. Initial lookup is advisory; recheck inside Lua to prevent concurrent dispatchers selecting the same host. Use Redis server time or a consistent clock.

Illustrative Lua reservation (admission state only; production must also validate ownership epoch, task version and durable dispatch intent):

```lua
-- KEYS: eligibility, ready, hoststate, inflight
-- ARGV: host, now_ms, attempt_token, lease_expiry_ms
local host, now = ARGV[1], tonumber(ARGV[2])
local eligible = redis.call('ZSCORE', KEYS[1], host)
if not eligible or tonumber(eligible) > now then return nil end
local pending = tonumber(redis.call('HGET', KEYS[3], 'dispatch_pending') or '0')
local limit = tonumber(redis.call('HGET', KEYS[3], 'dispatch_limit') or '1')
local backoff = tonumber(redis.call('HGET', KEYS[3], 'backoff_until') or '0')
if pending >= limit or backoff > now then return nil end
local task = redis.call('ZPOPMAX', KEYS[2], 1)
if #task == 0 then redis.call('ZREM', KEYS[1], host); return nil end
redis.call('HINCRBY', KEYS[3], 'dispatch_pending', 1)
redis.call('ZADD', KEYS[4], ARGV[4], ARGV[3])
local delay = tonumber(redis.call('HGET', KEYS[3], 'delay_ms') or '1000')
if pending + 1 >= limit or redis.call('ZCARD', KEYS[2]) == 0 then
 redis.call('ZREM', KEYS[1], host)
else
 redis.call('ZADD', KEYS[1], now + delay, host)
end
return task
```

This fragment is not a complete executable workflow: persist token-to-task mapping and dispatch state, validate versions, and release counters idempotently. Redis scripts cannot publish Kafka messages or transact with Cassandra. All accessed keys must be declared and share a slot. Bound script work to avoid blocking Redis.

## 10. Actual HTTP execution permits

Admission spacing is not HTTP spacing: Kafka may delay tasks and deliver them together. Fetcher must acquire a separate execution permit immediately before sending HTTP. Atomically check current backoff, next HTTP start, active count, task token and robots policy; reserve execution slot and advance next start. On denial defer/reschedule rather than spin. On completion release exactly that attempt's permit and update host eligibility. Dispatch pending and actual execution counters are separate, not double-counted. With one outstanding dispatch per host, retain reservation until completion for simpler coordination.

Use bounded HTTP deadlines, token-aware completion and lease recovery. A lease expiry alone does not prove an old HTTP request stopped; cancel/timeout requests and use conservative cooldown during uncertain failover. Strict global politeness may require a single fenced host egress owner or stronger coordination than asynchronously replicated Redis. Redirect targets and browser subrequests also need appropriate permissions and limits.

## 11. Scaling the frontier

| Component | Illustrative sizing |
|---|---|
| Logical frontier shards | 1,024 |
| Loaders / dispatchers | 32 each, 32 shards each |
| Redis primaries | 64, average 16 frontier shards each |
| Active hosts | 500K, average 7,813 per primary |
| Upcoming tasks | 15M, average 234,375 per primary |
| Cassandra rows per shard/bucket | 14,648 average |
| Dispatches per dispatcher | 1,563/s |
| Dispatches per frontier shard | 49/s |
| Poll every 100 ms | 10,240 eligibility polls/s globally, ~5 tasks per poll |
| Kafka partitions | 1,024 |
| Fetcher workers | 500 |

Retrieve batches of eligible hosts, reserve one URL each, pipeline scripts, batch Kafka publish. Adaptive polling: inspect earliest host score, sleep bounded duration, wake on new work, periodic fallback. A local min heap can track wakeups for assigned frontier shards. No Redis KEYS scan or per-host timer needed.

At 13 illustrative logical mutations per crawl, 650K/s cluster-wide or 10,156/s per primary. This is not a benchmark. Memory estimate: 15M tasks * 256 B + 500K hosts * 1,024 B = 4.352 GB primary data, 8.704 GB with one replica; excludes overhead, backlog and fragmentation. Benchmark actual memory and skew.

### Hot hosts and backpressure

A host with 10M URLs at one request/s takes 116 days for one pass. Bound ready queue (e.g. 1,000, refill below 200); leave excess durable. A per-host time-bucket/priority query table can support refill, with extra storage buckets for large hosts and explicit due-time filtering. Track overdue entries and allow newly arrived high-priority URLs to compete. Storage sub-sharding must not split the host's shared rate limit. Five-minute horizon is not a hard bound: backlog, retries and late work require explicit admission caps.

## 12. Kafka, workers and recovery

Kafka ready tasks keyed by host ID; consumer groups pull partitions and run async HTTP requests. Kafka ordering alone does not guarantee HTTP spacing. Task payload includes URL ID, URL, host, schedule version, attempt token and deadline. At-least-once fetching is realistic.

Persist dispatch intent before publication or retain durable schedule until completion with recoverable attempt state. On crash between Redis reservation and Kafka publish, recover expired reservation and republish deterministic task ID. Commit consumer offsets only after durable result or durable handoff; concurrent processing must not skip unfinished offsets. Reject stale versions and fence old attempts. Idempotent completion prevents counter underflow. Redis recovery replays pending schedule and execution state, restores cooldowns conservatively and resumes bounded dispatch. Monitor queue lag, expired leases and reconciliation gaps.

## 13. Fetching, robots and recrawl

Robots.txt specifies crawl permissions; Crawl-delay is nonstandard. Sitemaps provide discovery and freshness hints, not guarantees. Meta robots and X-Robots-Tag govern indexing separately. Cache robots with expiry; respect DNS TTL, reuse HTTP connections, enforce timeout/size/MIME limits. Block private/internal addresses and validate DNS/redirects to prevent SSRF; sandbox parsers and browsers.

Store ETag and Last-Modified; send If-None-Match or If-Modified-Since. 304 updates crawl metadata without downloading or reindexing content. 200 requires extraction and fingerprint comparison. 429/503 back off; confirmed 404/410 remove from search; temporary outages do not immediately delete valid pages. Redirects require canonicalization and target permissions.

Priority measures importance, frequency measures desired revisit interval. Adaptive policy halves interval on meaningful change and doubles on unchanged content within min/max bounds. Use search demand, link authority, quality, change history and crawl cost. Avoid starvation and distinguish host budget from rate limit.

## 14. Crawler traps and extraction

Use priority-driven BFS-like discovery, not unbounded DFS. Limit depth, host daily budget, URL pattern count, path length, redirects, response size and rendering time. Detect infinite calendars, session parameters, faceted navigation and duplicate-content ratios. Extract main text, title, author, dates, language, canonical hints, structured data and outgoing links. Use HTML parser/Tika; route only necessary JavaScript pages to isolated browser workers.

## 15. Content deduplication and quality

URL dedup happens before scheduling; content dedup after extraction. Exact SHA-256 of normalized content enables blob sharing. SimHash/MinHash with LSH finds near-duplicate candidates; verify similarity before grouping. Preserve URL/link metadata even when content is shared. Canonical identity is not identical to blob identity: mirrors may diverge later. Spam classifier uses text, host reputation and link signals; accept, reject or quarantine. Human review is selective (0.1% of 5B is 5M cases). Retain minimal rejection state to avoid repeated waste.

## 16. S3 and document identity

URL ID U101 identifies a fetch location; document ID D501 identifies a stable searchable document; H1/H2/H3 identify content versions. URL registry maps U101 to D501. Aliases can map to same document after canonicalization, but identical content alone does not justify permanent merging.

```sql
CREATE TABLE documents (
 document_id text PRIMARY KEY, canonical_url_id text, canonical_url text,
 title text, language text, current_content_hash text,
 extracted_object_key text, raw_object_key text, content_version bigint,
 quality_score double, last_crawled_at timestamp, indexing_status text
);
CREATE TABLE document_versions (
 document_id text, content_version bigint, content_hash text,
 extracted_object_key text, raw_object_key text, crawled_at timestamp,
 PRIMARY KEY ((document_id),content_version)
) WITH CLUSTERING ORDER BY (content_version DESC);
```

Bucket version history for highly mutable documents. Store exact blob references; no S3 listing on lookup. Raw object example `raw/2026/12/12/U101/crawl-100000.html.gz`; at scale pack WARC archives by date/worker/batch with record offsets and lengths compatible with archive encoding. Extracted content `content/ab/abc123.txt.gz` keyed by hash. Five crawls H1,H1,H2,H2,H3 require only three unique extracted blobs. Keep raw HTML selectively for reprocessing.

## 17. Retention and why S3 is optional

Normal search reads Elasticsearch only. S3 is for independent index rebuilding, new extractors, offline embeddings/analytics, debugging and history. Elasticsearch retained source and snapshots may suffice for basic search; separate corpus avoids competing with online search and enables independent reprocessing. Choose extracted corpus plus selective raw retention for this scale.

Raw archives may expire after 30 days; previous versions after 30–90 days; current extracted content remains while referenced. These are example policies. Shared content-addressed blobs cannot be deleted purely by age. Use reference tracking or mark-and-sweep with grace period and concurrent-reference protection. Coordinate deletion with metadata, indexes, caches, embeddings and legal retention requirements. S3 lifecycle policies can transition/delete eligible raw archives.

## 18. Indexing and search freshness

Indexing event carries document ID, version, operation and blob reference. Persist content before publishing durable metadata/event. Indexer reads content and submits URL, title, body, language, dates, quality and PageRank to Elasticsearch. Lucene builds inverted indexes, term frequencies, positions and numeric/date fields. No manual posting-list construction required. Document-based sharding distributes documents; each shard has local inverted index. At 5B documents use multiple index groups/clusters if necessary, with coordinator merging Top-K and comparable scoring. Size by measured index bytes and query fan-out.

Stable document ID replaces old content on recrawl; monotonic versions reject late updates. Use versioned deletes and durable tombstones to prevent resurrection. Lucene marks old versions deleted, indexes new segments, refreshes for visibility and merges later. Unchanged content may still need metadata/ranking updates. Search returns title, URL and highlights from Elasticsearch directly; user clicks original site. No Cassandra/S3 read required. Freshness delay = discovery + scheduling + fetch + processing + indexing + refresh/cache delay. Cannot guarantee live-web freshness.

Link graph stored by source and destination document; Spark can compute PageRank periodically. Semantic search optionally embeds passages with document/version IDs; replace stale embeddings on updates. LLMs useful selectively for extraction and summaries, not every page.

## 19. Partitioning and caching

| Subsystem | Partition key |
|---|---|
| URL registry / Bloom filter | URL ID/hash |
| Schedule | Frontier shard + time bucket |
| Frontier ownership / Redis hash tag | Logical frontier shard derived from host |
| Host state / ready queues | Host within frontier |
| Kafka crawl tasks | Host ID |
| Fingerprints | Content hash |
| Near-duplicate lookup | LSH bucket |
| Document metadata/events | Document ID |
| Version history | Document ID + optional time bucket |
| Link graph | Source or destination ID |
| S3 | Content hash or date/batch |
| Elasticsearch | Document ID within index group |

Cache DNS, robots, connections, fingerprints and popular search results. Redis frontier is derived scheduling state, not an ordinary cache. Use TTL/invalidation for search caches; urgent removals need suppression.

## 20. Operational checklist and interview trade-offs

Monitor freshness by priority, host 429/503 rates, actual start spacing, duplicate fetch rate, overdue backlog, queue depth, Kafka lag, Redis Lua latency, Cassandra partition size, index lag and cost per useful page. Scale with virtual shards, bounded queues and backpressure. Prefer simple host scheduling over global weighted fairness until needed. Use durable event replay, ownership fencing, idempotency and conservative recovery. Do not promise exactly-once HTTP requests or perfectly fresh search results.

The key mental model: Cassandra stores durable URL and schedule state; Redis schedules hosts and their priority queues; Kafka distributes tasks; fetchers enforce actual politeness; S3 preserves the corpus; Elasticsearch serves search. These components solve different access patterns.

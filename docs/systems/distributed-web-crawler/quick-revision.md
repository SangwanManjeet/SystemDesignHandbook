---
status: draft
title: Distributed Web Crawler — Quick Revision
tags:
  - crawler
  - scheduling
  - politeness
---

# Distributed Web Crawler — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## Requirements and scale

Discover public URLs, crawl politely, extract useful content, deduplicate, classify spam, index and recrawl adaptively. Search serves an eventually consistent snapshot, not the live web.

Assume 5B URLs, 50K fetches/s, 500 ms mean fetch latency, 100 KB compressed response. One sequential fetcher at 60 ms/page takes 9.5 years. At target throughput one pass takes 27.8 hours, requires 25K concurrent requests and downloads up to 432 TB/day. These are illustrative, excluding retries and host constraints.

## Architecture

```mermaid
flowchart TD
 A[Seeds and discovered links] --> B[Normalize and deduplicate]
 B --> C[Cassandra URL registry and schedule]
 C --> D[Loader]
 D --> E[Redis due-time index]
 E --> F[Promoter: host priority queues]
 F --> G[Host eligibility index and dispatcher]
 G --> H[Kafka ready tasks]
 H --> I[Fetcher: execution permit and robots check]
 I --> J[Extract and classify]
 J --> A
 I --> K[Result processor: next crawl]
 K --> C
 J --> L[S3 corpus and Cassandra documents]
 L --> M[Kafka document events]
 M --> N[Elasticsearch]
```

## Cassandra scheduling

- URL registry partition key: SHA-256 of normalized URL; Cassandra hashes this key again for physical placement.
- Schedule primary key: `((frontier_shard, time_bucket), next_crawl_at, url_id, schedule_version)`.
- Only the first two fields determine the partition. Clustering fields order rows within it.
- Host hash selects a logical frontier shard; floor timestamp to five-minute UTC bucket.
- Discovery registers new URLs; result processor schedules recrawls; scheduling consumer materializes entries from durable events.
- Loaders query assigned shard/bucket pairs, including overdue work. Version checks reject obsolete entries.

## URL Frontier: the key mental model

| Redis key | Member | Score / value |
|---|---|---|
| `crawl:due:{F0}` | URL + version | Due timestamp |
| `crawl:ready:{F0}:news.com` | URL + version | Priority |
| `crawl:hosts:{F0}` | Host | Next eligible dispatch time |
| `crawl:hoststate:{F0}:news.com` | Hash fields | Delay, concurrency, backoff, execution state |
| `crawl:inflight:{F0}` | Task attempt | Lease expiry |

One priority sorted set per host is enough. One eligibility entry per host, updated with ZADD; no precomputed list of future requests. Promoter moves due URLs into host queues and registers hosts without resetting existing backoff. Dispatcher queries eligible hosts in batches, then Lua rechecks state and reserves one highest-priority URL per eligible host. Completion releases capacity and reinserts hosts with pending work. Hash tags co-locate keys for Lua.

Example: news.com has priorities 100,95,90,60,50,20. With one-second spacing and concurrency one, dispatch U1 at t=0, U2 at t=1, etc., assuming immediate delivery and short requests. If U1 takes five seconds, U2 cannot start before t=5. Other hosts proceed concurrently. Actual HTTP starts require a separate shared execution permit; Kafka delivery delays must not defeat politeness.

Priority determines order; politeness determines speed. Earliest eligible host first plus priority aging is the baseline; global weighted 60/30/10 allocation is optional and requires class-aware selection, not automatically provided by per-host queues.

## Scaling the frontier

1,024 logical shards, 32 loaders, 32 dispatchers, 64 Redis primaries, 1,024 Kafka partitions and 500 async fetchers are illustrative. Five-minute horizon = 15M tasks at steady state, not a hard memory bound. Average 14,648 tasks per schedule partition; 1,563 dispatches/s per dispatcher; 49/s per frontier shard. Poll every 100 ms: ~5 tasks per shard poll, 10,240 eligibility polls/s globally. Batch and pipeline, use adaptive wakeups. Bound per-host queues; leave excess backlog durable. At 13 logical mutations/crawl, ~650K mutations/s cluster-wide. Benchmark actual skew and Lua costs.

## Fetching and quality

Respect robots.txt (permissions, not standardized recrawl frequency), sitemap hints, host/domain/IP limits, Retry-After. Cache DNS and robots; reuse connections; use ETag/Last-Modified for 304. Protect against SSRF, redirects, oversized responses and crawler traps with budgets and URL-pattern limits. Use priority-driven BFS-like discovery. Separate expensive browser rendering.

URL dedup: normalize, hash, Bloom filter (positive requires confirmation), durable registry. Content dedup: SHA-256 exact; SimHash/MinHash + LSH near duplicates. Keep URL identity even when sharing content. Spam classifier accepts, rejects or quarantines; human review is selective.

## Storage and search

URL ID = fetch location; document ID = stable searchable identity; content hash = content bytes. Cassandra maps URL to document and document to current version/blob. S3 stores content-addressed extracted text and optionally short-lived raw WARC archives. S3 is NOT on normal search path; useful for rebuilding, extraction improvements, offline AI and history. Shared blobs require reference-aware GC; raw archives can use lifecycle rules.

Elasticsearch stores URL, title, body, ranking features and version; Lucene builds inverted/positional indexes. Document-based sharding; coordinator merges local Top-K. Use stable document IDs and monotonic versions for updates/deletes. Refresh makes changes searchable; immutable segments merge later. Search returns snippets and URLs directly; user visits original site. S3 is optional if retained Elasticsearch source and snapshots suffice.

## Correctness and partitioning

Kafka at-least-once; deterministic task IDs, durable dispatch intents, leases and fencing; recover missed buckets and failed publication. Redis is derived, rebuild from durable schedule/execution state. Preserve host cooldown on failover. Partition registry by URL, frontier/Kafka crawl tasks by host, schedule by frontier+time, fingerprints by hash, document events/index by document ID, link graph by source/destination, S3 by content hash or date/batch.

## Interview takeaway

The frontier schedules hosts, not merely URLs. Cassandra answers what is due soon; Redis answers what is due now, which host is eligible and which URL has highest priority; Kafka distributes work; fetchers enforce actual request politeness; Elasticsearch serves search independently.

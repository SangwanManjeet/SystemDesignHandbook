---
status: draft
title: Typeahead Suggestion System — Interview Deep Dive
tags:
  - autocomplete
  - trie
  - mapreduce
---

# Typeahead Suggestion System — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

This is a proposed interview design, not a claim about a proprietary search engine. Timing and capacity assumptions are illustrative.

## 1. Requirements

Return top 10 safe prefix completions within 200 ms end-to-end; support locale, personalization, fresh trends and typo fallback. Read-heavy workload; eventual consistency for popularity. Urgent privacy removals must not wait for rebuilds.

## 2. Architecture

```mermaid
flowchart TD
 U[Client] --> LB[Load balancer]
 LB --> S[Suggestion Service]
 S --> L[Local Caffeine cache]
 L -->|miss| R[Redis Cluster]
 R -->|miss| T[Trie serving replicas]
 S --> F[User features]
 S --> D[Delta index]
 S --> Q[LightGBM ranking and safety]
 Q --> U
 U -->|Submitted search| C[Collection service]
 C --> K[Kafka]
 K --> O[S3 raw logs]
 O --> A[Spark MapReduce]
 A --> DB[Cassandra statistics]
 A --> P[S3 Parquet]
 P --> B[Trie builders]
 AI[Offline LLM enrichment] --> B
 B --> I[S3 binary snapshots]
 I --> T
 B --> Z[ZooKeeper]
 Z --> S
 Z --> T
 K --> FL[Flink]
 FL --> D
```

Suggestion Service orchestrates reads; Assembler collects events, aggregates statistics and publishes indexes. Neither Cassandra nor batch processing is required on the normal read path.

## 3. API and client

`GET /suggest?q=system%20des&locale=en-IN&limit=10`

```json
{"indexVersion":42,"suggestions":[{"text":"system design"},{"text":"system design interview"}]}
```

Normalize Unicode, case and whitespace consistently, preserving meaningful trailing spaces. Debounce, cancel obsolete requests and ignore responses with older sequence IDs. Count submitted searches, not keystrokes. Log impressions and selections separately.

## 4. Phrases in memory

A space is a character like any other. A terminal node can also have children. Radix compression combines unbranched paths, not necessarily whole words.

```mermaid
flowchart TD
 R[Root] --> S[system]
 S --> A[architecture: 2000]
 S --> D[design: 10000]
 S --> P[programming: 1000]
 D --> I[interview: 8000]
 D --> T[tutorial: 4000]
 D --> C[course: 3000]
 I --> Q[questions: 6000]
```

Edges after system include leading spaces. Prefix `system des` ends inside the compressed edge ` design`; the destination subtree supplies valid completions. Store child offsets, terminal phrase ID and Top-K offsets. Keep a phrase dictionary rather than duplicating strings at every node.

### JavaScript learning implementation

Fresh build with distinct phrases and fixed scores; not production binary representation.

```javascript
class TrieNode {
  constructor() { this.children = new Map(); this.topK = []; this.terminal = false; }
}
class Trie {
  constructor(k = 50) { this.root = new TrieNode(); this.k = k; }
  add(node, phrase, score) {
    node.topK.push({phrase, score});
    node.topK.sort((a,b) => b.score-a.score || a.phrase.localeCompare(b.phrase));
    node.topK.length = Math.min(node.topK.length, this.k);
  }
  insert(phrase, score) {
    let node = this.root;
    this.add(node, phrase, score);
    for (const ch of phrase) {
      if (!node.children.has(ch)) node.children.set(ch, new TrieNode());
      node = node.children.get(ch);
      this.add(node, phrase, score);
    }
    node.terminal = true;
  }
  search(prefix) {
    let node = this.root;
    for (const ch of prefix) {
      node = node.children.get(ch);
      if (!node) return [];
    }
    return node.topK;
  }
}
const trie = new Trie(3);
trie.insert('system design', 10000);
trie.insert('system design interview', 8000);
trie.insert('system architecture', 2000);
console.log(trie.search('system d'));
```

Production builders can use postorder traversal: merge each child's Top-K and own terminal phrase using a bounded min heap. Under consistent scores and tie-breaking, a candidate excluded from a child's Top-K cannot enter the parent's Top-K. Lookup O(P + K) with efficient edge selection. Score decreases and deletions require recomputation from complete candidates, not just retained lists.

## 5. Trie serving cluster

A custom distributed application service, not a mandatory database product. Each server exposes gRPC, runs a lookup engine and holds a compact read-only index in RAM or memory-mapped SSD.

```mermaid
flowchart TD
 S[Suggestion Service] --> RT[Cached routing table]
 RT --> A[Shard 1: a-f]
 RT --> B[Shard 2: g-r]
 RT --> C[Shard 3: s-z]
 A --> A1[Node 1]
 A --> A2[Node 2]
 B --> B1[Node 3]
 B --> B2[Node 4]
 C --> C1[Node 5]
 C --> C2[Node 6]
 I[S3 snapshots] -. load .-> A1
 I -. load .-> A2
 I -. load .-> B1
 I -. load .-> B2
 I -. load .-> C1
 I -. load .-> C2
 Z[ZooKeeper] -. metadata .-> RT
```

Shard = logical portion; node = server hosting one or more shards. All replicas download identical snapshots and serve reads independently.

### Cache miss walkthrough

Check L1 then Redis key `suggest:v42:IN:en:system des`. On miss route to shard 3 using local metadata; select a healthy replica and call:

```json
{"shardId":3,"prefix":"system des","limit":50,"indexVersion":42}
```

Server traverses local index, resolves phrase IDs and returns candidates. Cache shared candidates, merge delta and personal candidates, rank and filter. No S3 or Cassandra call on normal lookup.

Redis is partial and evictable; Trie covers the complete eligible corpus. Redis is optional because remote cache latency may rival remote Trie latency. Use local Caffeine cache, TTL, negative caching and request coalescing. Never share personalized results under a public cache key.

## 6. Sharding and metadata

Use adaptive lexicographic ranges, not hash of full phrase (which scatters prefix matches). Short prefixes spanning ranges use precomputed cross-shard Top-K or bounded scatter/gather. Split large shards; add replicas for hot shards. A hot single prefix needs caching or replication, not merely splitting.
ZooKeeper stores version, shard ID, range, snapshot URI, checksum, replica endpoints and readiness. A shard manager assigns replicas. Suggestion servers watch changes and cache routing locally. ZooKeeper is control plane, not data plane.

## 7. Aggregation and Cassandra

Example submitted event:

```json
{"eventId":"E1001","query":"System Design Interview","region":"IN","language":"en","timestamp":"2026-12-07T10:15:00Z"}
```

Kafka buffers; S3 archives. Deduplicate event IDs within correction horizon; normalize and filter abuse. Spark mappers count full phrases locally.

| Mapper | Local counts |
|---|---|
| M1 | system design: 2; redis cluster: 1; system design interview: 1 |
| M2 | kafka consumer: 1; redis cluster: 1; system design: 1 |
| M3 | kafka consumer: 1; system design interview: 1; system design: 1 |

Shuffle by phrase, locale and time bucket. Reducers produce system design: 4; all other phrases: 2 each. Hot phrases can use salted partial aggregation before final merge.

```sql
CREATE TABLE query_frequency_by_day (
 normalized_query text, region text, language text,
 day date, hour int, frequency bigint,
 PRIMARY KEY ((normalized_query, region, language, day), hour)
);
CREATE TABLE query_statistics (
 normalized_query text, region text, language text,
 lifetime_count bigint, last_1h_count bigint,
 last_24h_count bigint, last_7d_count bigint,
 ranking_score double, updated_at timestamp,
 PRIMARY KEY ((normalized_query, region, language))
);
```

Previous lifetime count 10000 + new hour 400 = 10400. Blindly incrementing on retries risks 10800. Instead upsert the complete bucket:

```sql
INSERT INTO query_frequency_by_day
(normalized_query, region, language, day, hour, frequency)
VALUES ('system design','IN','en','2026-12-07',10,400);
```

Same bucket replay is idempotent. Recompute late-event corrections; prevent stale jobs overwriting newer results using versioned publication or controlled writer ordering. Materialize rolling totals from a consistent cutoff and durable historical rollups. Cassandra counter columns are unnecessary.

Builders need bulk reads, not point lookups. Prefer Spark exporting versioned Parquet partitioned by index shard and build bucket. Alternatively maintain:

```sql
CREATE TABLE queries_by_index_shard (
 region text, language text, shard_id int, build_bucket int,
 normalized_query text, phrase_id bigint, ranking_score double,
 PRIMARY KEY ((region, language, shard_id, build_bucket), normalized_query)
);
```

Build buckets prevent oversized partitions. Avoid full scans of query_statistics for each builder.

## 8. Persistence and deployment

| Option | Trade-off |
|---|---|
| Cassandra node records | Sequential remote lookups or costly reconstruction |
| Prefix-to-Top-K KV | One lookup but duplicates lists |
| Serialized radix Trie in S3 | Compact local lookup, immutable publication |

Choose S3 snapshots. Binary file contains header/version, node table, edge labels and destination offsets, Top-K table and phrase dictionary. Persist offsets, not process pointers.

```text
s3://trie-index/v42/IN/en/manifest.json
s3://trie-index/v42/IN/en/shard-03.bin
```

Build and validate; publish manifest with checksums; replicas download to SSD, verify, load/mmap and warm; mark ready; switch routing only when required shards are ready; drain old requests. Retain previous version for rollback. Budget memory for two versions or roll replicas. Cache namespace includes index version.

## 9. Freshness and ranking

Base rebuild every six hours, Flink delta refresh every minute (illustrative). Delta tracks new and trending phrases. Merge and deduplicate candidates, combine compatible scores and use event/offset cutoff to avoid double counting. Expire trends even without new events. Apply urgent suppression on every response.
Offline score combines normalized frequency, recent growth, region and quality. Online LightGBM reranks top 50 using user/session features, returning top 10. Retrieve personal history separately if needed. Train on impressions, selections and search satisfaction; account for position bias. Fallback to precomputed order with safety checks.

## 10. Generative AI

Offline LLM generates long-tail completions from existing queries, emerging topics and content catalogs. Example: redis cluster resharding without downtime. Validate safety, searchability, prefix compatibility and deduplicate. Store source, predicted relevance, quality and observed count separately; generated phrases start with zero observed searches. Embeddings enrich ranking, not replace literal prefix matching. Fuzzy prefix/edit distance handles typos. Optional small online model for long sparse prefixes must have strict timeout and not block standard response.

## 11. Latency and capacity

Illustrative 200 ms budget: network 60, gateway 5, Redis 3, Trie miss 5, features 10, ranking 15, safety 7, reserve 95. Include debounce in reserve if measured from last keystroke. Parallelize independent fetches. These are not measured latencies.
100M phrases x 25 characters gives up to 2.5B character nodes before sharing. Assume 500M retained nodes, 24 bytes metadata and 10 x 8 bytes candidate references: 52 GB excluding edges, dictionary and replicas. Top 50 raises memory significantly. Measure actual compression. At 1M QPS and 95% Redis hit rate, 50K QPS reaches Trie assuming one lookup per miss; Redis still receives 1M QPS without L1. Size replicas by benchmarks.

## 12. Partitioning summary

| Component | Key |
|---|---|
| Kafka | Event ID or user ID |
| Spark input | File splits/time |
| Reducer | Phrase + locale + bucket |
| Hot aggregation | Reducer key + salt |
| Cassandra history | Phrase + locale + day |
| Cassandra stats | Phrase + locale |
| Trie | Adaptive lexicographic ranges |
| Build files | Version + locale + shard + bucket |
| Redis | Version + locale + prefix |
| User features | User ID |
| ZooKeeper | Index/shard identifiers |

## 13. Reliability and interview trade-offs

| Failure | Response |
|---|---|
| Redis unavailable | Bypass with rate limits and local cache |
| Trie replica fails | Route to healthy replica |
| All replicas fail | Restore from S3; safe cached fallback |
| Builder fails | Keep previous version |
| Corrupt snapshot | Reject checksum mismatch; rollback |
| ZooKeeper unavailable | Last known routing where safe |
| Ranking timeout | Precomputed order plus safety |
| Bot manipulation | Abuse filtering and distinct-user thresholds |
| Sensitive queries | Privacy filtering and restricted logs |
| Urgent removal | Runtime suppression independent of rebuild |

Monitor p99 latency, hit rate, shard memory/QPS, index age, build failures, delta lag and suggestion satisfaction. Limit raw log retention. Alternatives include Elasticsearch completion suggester, Redis Search and materialized prefix KV; benchmark before choosing a custom cluster.

**Interview recap:** Separate statistics from compiled indexes. Precompute Top-K, shard by prefix, replicate immutable snapshots, cache shared results and keep expensive AI off the critical path.

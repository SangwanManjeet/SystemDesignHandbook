---
status: draft
title: Typeahead Suggestion System — Quick Revision
tags:
  - autocomplete
  - trie
---

# Typeahead Suggestion System — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## Requirements

Return top 10 safe prefix completions within 200 ms end-to-end. Support regional popularity, personalization, trends and high availability. Popularity can be eventually consistent.

```mermaid
flowchart TD
 C[Client] --> S[Suggestion Service]
 S --> L[Local cache]
 L -->|miss| R[Redis]
 R -->|miss| T[Trie cluster]
 S --> D[Delta index]
 S --> F[User features]
 S --> M[Rank and filter]
 C -->|Completed searches| K[Kafka]
 K --> O[S3 logs]
 O --> A[Spark aggregator]
 A --> DB[Cassandra statistics]
 A --> B[Trie builder]
 AI[Offline LLM] --> B
 B --> I[S3 snapshots]
 I --> T
 B --> Z[ZooKeeper metadata]
 Z --> S
 K --> FL[Flink]
 FL --> D
```

## Core decisions

- Trie stores complete phrases including spaces; compress unbranched edges into radix paths. Store phrase IDs and precomputed top 50 at relevant nodes; return top 10 after reranking. Lookup O(P + K).
- Trie cluster is a custom read-only gRPC service: each node loads assigned shards into RAM from S3 snapshots. Replicas serve identical immutable indexes; no primary needed.
- Redis caches shared prefix results, not the full index. Optional: remote Redis may be no faster than remote Trie lookup. Local cache handles hottest prefixes.
- Assembler logs completed searches, not keystrokes. Spark groups by full normalized phrase, region, language and time bucket. Upsert absolute counts to avoid double counting on retries.
- Cassandra stores hourly counts and materialized rolling statistics; S3 stores raw logs, Parquet build inputs and binary Trie snapshots.
- ZooKeeper stores routing ranges, versions, replica readiness and snapshot locations; not Trie data.

## Partitioning

| Component | Key |
|---|---|
| Kafka | Event ID or user ID |
| Aggregation | Phrase + locale + time bucket |
| Cassandra history | Phrase + locale + day; hour clustering |
| Trie | Adaptive lexicographic ranges |
| Redis | Version + locale + prefix |
| User features | User ID |

Short prefixes spanning shards use precomputed cross-shard Top-K. Split large shards; replicate hot shards.

## Freshness and ranking

Base rebuild every six hours and Flink delta refresh every minute (illustrative). Merge candidates, deduplicate, use a consistent cutoff. Warm new snapshots before switching versions. Cache keys include version. Rank by frequency, freshness, quality and user affinity using LightGBM. Offline LLM generates validated long-tail completions; never invent observed frequency. No mandatory LLM per keystroke.

## Failure handling

Redis outage: bypass with overload protection. Trie replica failure: route to another replica. Builder failure: keep last good version. Corruption: verify checksum and rollback. Ranking timeout: precomputed order, still apply safety filters. Urgent removals: runtime suppression even on cache hits.

**Interview takeaway:** Cassandra stores statistics, S3 stores compiled indexes, RAM serves the Trie, Redis optionally caches results.

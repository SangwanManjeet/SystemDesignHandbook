---
status: draft
tags:
  - search
  - indexing
---

# Distributed Search System

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** design the full-text search engine itself (Lucene-style internals), not Elasticsearch as a black box: CRUD, keyword and phrase search, filters, ranking, sorting and pagination. Upstream ingestion (CDC, Kafka, crawler), a Redis result cache and semantic retrieval are covered as optional extensions.

!!! info "Draft"
    Both documents are written and awaiting review. Numbers are illustrative assumptions; see each document's notes on what is proposed vs documented Elasticsearch behaviour.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How are documents tokenised and stored in an inverted index? | [Deep Dive §5, §7](deep-dive.md#5-index-structures-and-multi-word-queries) |
| How is the index sharded, and how does scatter-gather query execution work? | [Deep Dive §8, §11](deep-dive.md#8-partitioning-and-cassandra-alternative) |
| How fresh are search results after a write (near-real-time indexing)? | [Deep Dive §9, §10](deep-dive.md#9-core-write-path-and-segment-lifecycle) |
| How are relevance scores and pagination merged across shards? | [Deep Dive §6, §12](deep-dive.md#12-pagination) |
| How does semantic and hybrid search extend the engine? | [Deep Dive §16](deep-dive.md#16-semantic-and-hybrid-search-extension) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--draft">Draft</span> |

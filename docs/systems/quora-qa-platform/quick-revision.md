---
status: draft
title: Quora-like Q&A Platform — Quick Revision
tags:
  - qa-platform
  - feeds
  - semantic-search
---

# Quora-like Q&A Platform — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

> Proposed interview architecture, not verified production internals. Numbers are illustrative.

## Architecture

```mermaid
flowchart TD
 C[Client] --> API[API services]
 API --> SQL[(Sharded MySQL)]
 SQL --> O[Transactional outbox / CDC]
 O --> K[Kafka]
 K --> F[Feed workers]
 K --> E[Embedding workers]
 K --> R[Quality and interest workers]
 F --> CA[(Cassandra read models)]
 R --> CA
 E --> V[(Vector database)]
 API --> FS[Feed and search services]
 FS --> CA
 FS --> V
 FS --> RE[(Redis caches)]
 FS --> SQL
```

MySQL is the relational store; Qdrant is an illustrative vector database choice (any ANN-capable vector store fits). Media can use S3 and a CDN as an illustrative extension.

## Requirements and core decisions

Questions/answers with media, votes, comments, semantic question search, precise duplicate suggestions, personalized feed, useful-answer ranking. Favor low latency, availability and eventual consistency for projections. SQL owns content and explicit subscriptions; Cassandra owns read models; Redis serves hot data; Kafka transports changes; ANN vector retrieval replaces Elasticsearch in this design.

## Data model and partitioning

| Store / table | Key | Purpose |
|---|---|---|
| SQL questions / answers | question ID / answer ID | Authoritative content |
| answers_by_user | author ID | Author timeline |
| answers_by_topic | topic ID | Shared topic timeline |
| answers_by_question | question ID | Question answers |
| following_by_user / topics_by_user / questions_followed_by_user | user ID | Explicit subscriptions |
| followers_by_user | author ID | Fan-out recipients |
| followers_by_topic | topic ID + bucket | Large reverse lists |
| feed_inbox_by_user | user ID | Materialized feed IDs |
| user_topic_interests | user ID, topic ID | Inferred affinity |
| Vector index | question or answer ID + version | Semantic retrieval |
| Redis | question ID / user + session | Top answers / ranked feed |

Bucket large partitions by time or hash as appropriate; exact layouts are not finalized.

## Feed generation

```mermaid
flowchart LR
 A[AnswerCreated] --> B[Author timeline]
 A --> C[Shared topic timelines]
 A --> D[Normal author follower inboxes]
 B --> E[Feed API]
 C --> E
 D --> E
 F[Followed questions and recommendations] --> E
 E --> G[Merge / rank / filter]
 G --> H[Redis session]
```

A101 on Kafka and Distributed Systems creates one author entry and two topic entries. Push to normal-author followers; pull celebrity timelines and shared topics on read. On open/refresh retrieve sources in parallel, deduplicate, filter, rank and batch hydrate. Cache ordered IDs for 15 minutes (example); scroll reuses session. Explicit subscriptions are SQL-authoritative; projections need read-your-writes handling.

## Semantic search and recommendations

Question embeddings serve search and duplicate suggestions; answer embeddings (question + answer) serve recommendations. Generate asynchronously per version. ANN retrieves candidates; optional equivalence verification improves duplicate precision. Do not treat semantic similarity as proof of equivalence.

Activity events keyed by user ID update interests: short read +1, long read +3, upvote +5, bookmark +8, downvote -3, not interested -10. User vector = normalized recency-weighted sum of interacted answer vectors. Retrieve 300 topic, 500 ANN, 100 trending candidates (examples). Score normalized features: 0.40 semantic + 0.25 topic + 0.25 quality + 0.10 freshness. Feed service performs final ranking. No generative LLM needed for candidate retrieval.

## Answer ranking

Store independent quality scores, not absolute ranks. Vote changes update only affected scores. Freshness can decay at read time (30-day half-life example). Cassandra durable scores and bounded top-answer projections; Redis sorted sets for hot questions. Mutable score clustering keys require delete/insert and create tombstones. Cache miss: fetch bounded candidates and scores, rerank. 2B × 100 B = 200 GB raw / 600 GB with three copies, excluding overhead.

## Comment ordering

Explicit parent/root IDs capture replies, not implicit causality between top-level comments. Kafka append order and timestamps do not guarantee causal commit order. For strict chronological visibility use per-post transactional sequence and contiguous watermark; buffer gaps and use skip markers. For hot posts consider causal context tokens and dependency-aware delivery. Lamport/vector clocks alone do not enforce visibility. Display ranking is distinct from causal visibility.

## Interview trade-offs

| Problem | Decision |
|---|---|
| Celebrity or topic fan-out | Pull shared timelines |
| Duplicate question | Precision-first semantic retrieval + verification |
| Changing answer ranks | Independent scores |
| Stale feed references | Filter on serving path |
| Hot comment post | Sequence bottleneck vs causal protocol |

Open: incremental user vectors, decay, multi-interest representation, ranking evaluation, production sizing and detailed causal replication protocol.

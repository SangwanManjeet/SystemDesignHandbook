---
status: draft
title: Quora-like Q&A Platform — Interview Deep Dive
tags:
  - qa-platform
  - feeds
  - semantic-search
---

# Quora-like Q&A Platform — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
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

## Requirements

Questions and answers with text/images/video; votes and comments; question search; personalized feed; useful-answer ranking; AI duplicate question suggestions prioritizing precision. Scalability, availability, low latency and eventual consistency. Search is semantic (embedding-based) rather than Elasticsearch keyword search.

### Search and ranking

Embed questions for ANN semantic search and duplicate detection; optionally rerank/verify equivalence. Embed answers separately for recommendations, since answers to the same question can discuss different subjects. Generate embeddings asynchronously on publication or edit via Kafka workers. SQL authoritative content, Cassandra read models, Redis hot caches, vector database for retrieval.

Store independent answer quality scores rather than absolute ranks. Vote changes update affected scores; other answers need not be rewritten merely because their positions change. Freshness can be evaluated at read time (illustrative half-life 30 days). Kafka transports events, not permanent ranking state. Cassandra durable scores, bounded top-answer projections, Redis sorted sets for hot questions. Changing Cassandra clustering-key scores requires delete/insert and causes tombstones. On cache miss retrieve bounded candidates and durable scores, calculate missing features, rank and cache. Two billion records at 100 bytes each = 200 GB raw, 600 GB with three copies, excluding overhead.

### Feed service

Twitter conceptual model: author timeline, following timeline (hybrid fan-out), For You recommendations (on demand/cache or precompute for active users). Quora adds topic and question subscriptions.

Tables and keys:

- answers_by_user: author_id
- answers_by_topic: topic_id
- answers_by_question: question_id
- following_by_user: user_id
- followers_by_user: author_id
- topics_by_user: user_id
- followers_by_topic: (topic_id, bucket)
- feed_inbox_by_user: user_id
- questions_followed_by_user: user_id

Feed Worker consumes AnswerCreated from SQL transactional outbox/CDC/Kafka. For A101 by AuthorA on Kafka and Distributed Systems: write author timeline once, topic timelines twice, and follower inboxes for normal authors. Skip inbox fan-out for celebrities; pull their author timelines on read. Shared topic timelines avoid writes to millions of subscribers. Use buckets for large partitions.

Feed API on open/refresh queries inbox, celebrity timelines, followed topics/questions and recommendations in parallel; merges, deduplicates, filters, ranks, caches ordered IDs in Redis (illustrative 15-minute session), hydrates content in batches. Scroll uses cached session. Candidate generation is database retrieval, not generative LLM. Explicit subscriptions are authoritative in SQL with Cassandra forward/reverse projections and read-your-writes handling.

### Recommendation service

Separate candidate provider returning answer IDs and scores. Activity events partitioned by user_id; User Interest Worker updates user_topic_interests (user_id, topic_id, score, updated_at). Illustrative weights: short read +1, long read +3, upvote +5, bookmark +8, downvote -3, not interested -10. Impressions are weak signals. Inferred interests differ from explicit subscriptions.

Answer Embedding Worker embeds question + answer once per version. User vector initially normalized weighted sum of interacted answer vectors, with recency weights. User vectors retrieved by ID from feature store, not necessarily vector DB. At request time retrieve topic candidates from Cassandra, semantic candidates from ANN answer vector search, trending candidates from Redis. Example budgets 300/500/100. Filter deleted/blocked/muted/consumed content. Example score = .40 semantic similarity + .25 topic affinity + .25 quality + .10 freshness, normalized features. Feed Service performs common final ranking. Generated recommendations need not be permanently stored. Open topics: incremental vectors, decay, multiple interests, trained ranking and evaluation.

## Distributed comment ordering

Explicit replies store comment_id, post_id, parent_comment_id, root_comment_id, user_id, content, created_at, status. Validate parent against authoritative state. Cassandra projections: comments_by_id, root_comments_by_post, replies_by_thread, optional replies_by_parent. Partition Kafka by root_comment_id for thread-local ordering or post_id for post-wide ordering; hot posts/threads are bottlenecks. Kafka preserves append order, not necessarily causal commit order; use ordered outbox or dependency-aware processing.

Independent top-level comments can also refer to earlier comments without using Reply. Parent IDs alone cannot capture this. Read C1 -> write C2 -> read C2 -> write C3 establishes implicit causality. Physical timestamps/Snowflake IDs alone cannot guarantee causal order due to clock skew.

Approaches: post-level transactional sequence with contiguous visibility watermark (buffer gaps, use skip markers); client causal context token returned on reads and submitted on writes; dependency-aware replication or read-time filtering; single leader with ordered replication. Lamport clock = max(local, received)+1; vector clocks distinguish dependencies/concurrency, but require delivery protocol. Storage order, causal visibility and display ranking are distinct. Popularity ranking may reorder independent comments. Post-wide sequence preferred if chronological display required; causal context considered for hot posts.

## Worked schemas and request paths

The following schemas are illustrative renderings of the logical keys; physical bucket sizing and SQL shard layout remain open.

```sql
CREATE TABLE answers (
  answer_id BIGINT PRIMARY KEY,
  question_id BIGINT NOT NULL,
  author_id BIGINT NOT NULL,
  content TEXT,
  version BIGINT NOT NULL,
  status VARCHAR(20),
  created_at TIMESTAMP
);
```

```sql
-- Cassandra projection, illustrative time bucketing
CREATE TABLE answers_by_topic (
  topic_id TEXT, time_bucket TEXT, answer_id BIGINT,
  author_id BIGINT, created_at TIMESTAMP,
  PRIMARY KEY ((topic_id, time_bucket), created_at, answer_id)
) WITH CLUSTERING ORDER BY (created_at DESC, answer_id DESC);
```

| Event | Projection writes |
|---|---|
| AnswerCreated A101 | AuthorA timeline; Kafka topic; Distributed Systems topic; eligible follower inboxes |
| AnswerEdited A101 v2 | Refresh answer embedding and content projection |
| Vote changed | Update affected answer quality score |

### Search versus duplicate detection

Search can return related questions; duplicate detection must establish that the intended question is equivalent. For example, “How does Kafka replicate partitions?” and “How does Kafka assign consumer partitions?” are related but not duplicates. Retrieve ANN candidates, optionally rerank/verify, and abstain when uncertain. Thresholds and evaluation data are not yet established.

### Ranking and pagination

An illustrative Redis key `top_answers:Q101` contains answer IDs scored by quality. If A102 rises above A101, update A102's score, not every answer's rank. Freshness may alter final ordering at read time; bounded candidate retrieval is an approximation unless candidate recall is guaranteed. For feed sessions, an opaque cursor can reference a session and position; recheck eligibility on every page. These cursor details are illustrative extensions.

```mermaid
flowchart TD
 A[User activity] --> K[Kafka keyed by user]
 K --> I[Interest worker]
 I --> F[Feature store]
 F --> R[Recommendation service]
 T[Topic timelines] --> R
 V[Answer ANN index] --> R
 G[Trending cache] --> R
 R --> S[Feed service final ranking]
 S --> C[Redis ordered session]
```

### Causal ordering worked example

C1 commits at sequence 1. A reader sees C1 and writes C2, then another reader sees C2 and writes C3. If a projection receives C3 before C2, a contiguous visibility watermark cannot advance past the missing sequence. Buffer C3 until C2 arrives or an authoritative skip marker resolves the gap. A causal token alternative records observed dependencies, but needs a delivery/visibility protocol. Neither a Lamport timestamp nor a Snowflake ID alone solves this.

## Interview walkthrough

1. Establish requirements and distinguish question search from answer recommendations.
2. Draw SQL/outbox/Kafka/Cassandra/vector/Redis architecture.
3. Explain independent quality scores and cache-miss candidate ranking.
4. Walk A101 through author, topic and follower timelines.
5. Explain user features, embeddings and runtime ranking.
6. Discuss comment causality, hot partitions and unresolved evaluation/sizing.

## Open questions

Incremental vectors, decay, multiple interests, trained ranking and evaluation, production sizing, detailed causal replication and hot-post trade-offs remain unresolved.

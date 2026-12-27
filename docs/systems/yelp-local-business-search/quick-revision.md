---
status: draft
title: Yelp-like Local Business Search — Quick Revision
tags:
  - geospatial
  - search
  - reviews
---

# Yelp-like Local Business Search — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## Requirements

Search nearby businesses by name, category, distance and rating; autocomplete; view business details, reviews and photos; submit reviews and photos. Target 200 ms search latency, high availability and eventual consistency of search and rating summaries. Review writes must be durable.

## Architecture

```mermaid
flowchart TD
 C[Client] --> G[API Gateway]
 G --> S[Search Service]
 S --> R[Redis candidate cache]
 S --> Q[Local Quadtree routing directory]
 Q --> E[Elasticsearch regional indexes]
 G --> P[Place and Review Services]
 P --> DB[Sharded PostgreSQL]
 P --> R
 G --> U[User Service]
 U --> UD[User PostgreSQL]
 DB --> K[Outbox CDC Kafka]
 K --> F[Flink rating aggregator]
 F --> DB
 K --> I[Indexing workers]
 I --> E
 K --> V[Cache invalidation]
 V --> R
 G --> M[Media Service]
 M --> O[S3]
 O --> CDN[CloudFront]
 CDN --> C
```

## Core decisions

| Component | Responsibility |
|---|---|
| PostgreSQL | Authoritative places, reviews, users, photo metadata |
| PostGIS | Optional authoritative spatial queries; not needed for normal search |
| Quadtree | Local directory of geographical bounds to Elasticsearch index names |
| Elasticsearch | Denormalized business documents; text, prefix, geo and rating filters |
| Redis | Shared search candidates, details, reviews, ratings, user profiles |
| Kafka + Debezium | Durable asynchronous change propagation |
| Flink | Rating and popularity aggregation |
| S3 + CDN | Photos and thumbnails |

## Search: two levels of pruning

Quadtree reduces distributed fan-out; Elasticsearch inverted indexes and BKD spatial indexes reduce local document work. Quadtree does not store individual businesses or physical server addresses.

Example: a 20 x 20 km region is split into NW=A, SW=B, SE=C and NE, which is further split into D/E/F/G. For user (9,11), radius 3 km, the intersecting cells are A,B,C,F. Search these indexes in one Elasticsearch request. Pizza Corner (8.5,12) is 1.12 km away; Pizza Express (11,9) is 2.83 km away; Pizza Palace (12,13) is outside at 3.61 km. Return the first two. Elasticsearch handles internal shard routing and merging.

## Read and write paths

- Search: normalize query → cache → Quadtree area lookup → Elasticsearch text + exact geo filter → rank → return summaries. No PostgreSQL join or lookup required.
- Details: place ID → directory → Redis/PostgreSQL; fetch reviews and photo metadata in parallel; hydrate reviewer profiles in batches.
- Write: PostgreSQL transaction + outbox → CDC/Kafka → indexing workers use Quadtree point lookup → Elasticsearch upsert. Use versions and handle moves/deletes.
- Review: durable review → rating aggregation → versioned summary → index and cache refresh. Return committed review immediately to author.

## Data model and partitioning

| Data | Key / partition |
|---|---|
| Places | Region, then hash place ID if needed |
| Reviews, photos, rating summaries | Place ID within region |
| Users | Hash user ID |
| Reviews by user | User ID, derived access table |
| Elasticsearch | Geographical index group, hash place ID within group |
| Kafka place/review events | Place ID |
| Redis | Hash of entity ID or normalized query + cell + filters |
| S3 | Place ID + photo ID |

Place directory maps stable place IDs to owning DB shards. Quadtree cells map to index groups, not necessarily one index per cell. Elasticsearch manages physical shard placement. Split large cells; replicate hot read shards. Backfill, replay CDC and switch versioned routing during migration.

## Ratings and ranking

Maintain sum, count and star histogram. Add 5-star: +5/+1; edit 5→3: -2/0; delete 3: -3/-1. Deduplicate events and publish absolute versioned summaries. Rank using text relevance, proximity, popularity and Bayesian rating `(v*R+m*C)/(v+m)`. LightGBM is an optional later improvement.

## Caching

| Key | Illustrative TTL |
|---|---|
| place:P101 | 30 min |
| rating:P101 | 1–5 min |
| reviews:P101:latest:first | 1–5 min |
| user:U101 | 30 min |
| suggest:v42:cell42:en:piz | 5 min |
| nearby:v42:cell42:pizza:3km:filters | 1–5 min |

Cache a sufficiently complete candidate superset for the expanded cell; exact distance filtering and reranking use actual coordinates. Bounded center Top-K is not guaranteed complete; fall back to Elasticsearch when needed. Short TTL for search caches, event-driven entity invalidation, urgent suppression independent of TTL. CDN serves image variants.

## Pagination and autocomplete

Reviews: keyset cursor `(created_at, review_id)`. Search: Elasticsearch PIT + search_after with stable tie-breaker. Autocomplete: edge n-grams/search_as_you_type, aliases, fuzzy matching, regional bias, category and popular-query suggestions. Return place IDs to avoid ambiguity.

## AI and reliability

Offline review summaries, embeddings and amenity extraction grounded in reviews; semantic retrieval with geo filters. No mandatory LLM per keystroke. Redis failure: bypass with limits. Index failure: replicas/rebuild. CDC lag: stale search allowed, urgent removals suppressed. Reconcile ratings against reviews. Moderate spam and photos.

## Interview takeaway

Start with PostgreSQL and Elasticsearch geo search. Add adaptive Quadtree routing only when shard fan-out warrants it. PostGIS is useful for authoritative spatial operations, not a required second search engine. Search from denormalized documents; fetch authoritative details only when selected.

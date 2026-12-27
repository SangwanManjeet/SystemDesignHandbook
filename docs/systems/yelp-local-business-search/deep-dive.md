---
status: draft
title: Yelp-like Local Business Search — Interview Deep Dive
tags:
  - geospatial
  - quadtree
  - elasticsearch
  - reviews
---

# Yelp-like Local Business Search — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

This is an independent interview architecture, not a claim about Yelp's actual implementation. All sizes, thresholds and latency budgets are illustrative.

## 1. Requirements and capacity

Functional: business discovery by name/category/location, autocomplete, business details, ratings, paginated reviews and photos, review and photo submissions. Nonfunctional: fast search (illustrative 200 ms end-to-end), availability, durable writes, eventual search consistency, moderation and read-your-own-write for reviews.

Assume 100M businesses, 200M users, 2B reviews, 20M daily active users and 10 searches/user/day. That is 200M searches/day, approximately 2,315 average QPS and 23,150 peak QPS at 10x. Autocomplete is additional traffic. At 2 KB/review, raw review storage is 4 TB. At 20 photos/business and 1 MB/photo, originals occupy 2 PB, excluding variants and replication.

## 2. Architecture

```mermaid
flowchart TD
 C[Client] --> G[Gateway]
 G --> S[Search and Autocomplete]
 S --> R[Redis]
 S --> Q[Local Quadtree directory]
 Q --> E[Elasticsearch]
 G --> P[Place Service]
 G --> W[Review Service]
 G --> U[User Service]
 G --> M[Media Service]
 P --> DB[Regional PostgreSQL]
 W --> DB
 U --> UD[Hash sharded user DB]
 P --> R
 W --> R
 U --> R
 M --> O[S3]
 O --> CDN[CDN]
 CDN --> C
 DB --> K[Outbox CDC Kafka]
 K --> F[Flink rating aggregator]
 F --> DB
 K --> I[Index workers]
 I --> E
 K --> V[Cache invalidation]
 V --> R
 PM[Geographical partition manager] --> Z[ZooKeeper routing version]
 Z --> Q
 Z --> I
```

Search Service owns query interpretation and geographical routing. Elasticsearch owns document retrieval and distributed query execution. Place/Review/User services own authoritative records. Media Service issues presigned upload URLs. Kafka carries changes asynchronously.

## 3. APIs

| API | Purpose |
|---|---|
| GET /search?q=pizza&lat=...&lon=...&radius=3000 | Search business summaries |
| GET /suggest?q=piz&cell=... | Autocomplete |
| GET /places/{id} | Business details |
| GET /places/{id}/reviews?cursor=... | Paginated reviews |
| POST /places/{id}/reviews | Create review with idempotency key |
| PATCH /reviews/{id} | Edit owned review |
| DELETE /reviews/{id} | Delete owned review |
| POST /places/{id}/photos/uploads | Initiate photo upload |

Search returns place ID, name, address, coordinates, distance, rating, review count, thumbnail URL and cursor. Detail page fetches richer records independently.

## 4. PostgreSQL versus Elasticsearch versus PostGIS

PostgreSQL is authoritative. Elasticsearch is a denormalized derived search index. Normal search does not query both databases sequentially. Elasticsearch can handle text, rating and geo-distance filtering together and return complete search cards. Details by place ID use a normal B-tree primary key, not a spatial index.

PostGIS is optional in this design. Use it if authoritative spatial operations are required: detecting potential duplicate businesses near a submitted address, spatial joins with administrative polygons, validating coordinates against service areas, bulk regional exports or auditing the search index. It can also serve a restricted nearby-only fallback if capacity allows. It is not an equivalent full-text ranking fallback. If none of these access patterns is needed, store latitude/longitude in ordinary PostgreSQL columns and omit the spatial index. A GiST index has storage and write overhead.

Example authoritative spatial query with geography (meters):

```sql
SELECT place_id, name FROM places
WHERE ST_DWithin(location,
  ST_SetSRID(ST_MakePoint(77.5946,12.9716),4326)::geography, 100);
```

This could identify candidate duplicates; matching names and addresses still needs validation. PostGIS GiST and Elasticsearch BKD are independent local indexes; Quadtree is a distributed routing directory.

## 5. Authoritative data model

Illustrative per-shard PostgreSQL schemas (IDs globally unique; cross-shard foreign keys enforced by services rather than local SQL constraints):

```sql
CREATE TABLE places (
 place_id BIGINT PRIMARY KEY, region_id BIGINT NOT NULL,
 name TEXT NOT NULL, category TEXT, address TEXT,
 location GEOGRAPHY(Point,4326), price_level INT,
 status TEXT, version BIGINT NOT NULL, updated_at TIMESTAMPTZ
);
-- Optional when authoritative spatial queries are needed:
CREATE INDEX places_geo ON places USING GIST(location);
CREATE TABLE reviews (
 review_id BIGINT PRIMARY KEY, place_id BIGINT NOT NULL,
 user_id BIGINT NOT NULL, rating SMALLINT CHECK(rating BETWEEN 1 AND 5),
 review_text TEXT, status TEXT, helpful_count BIGINT DEFAULT 0,
 version BIGINT NOT NULL, created_at TIMESTAMPTZ NOT NULL,
 updated_at TIMESTAMPTZ
);
CREATE INDEX reviews_by_place ON reviews(place_id,created_at DESC,review_id DESC);
CREATE TABLE users (
 user_id BIGINT PRIMARY KEY, display_name TEXT, profile_photo_key TEXT
);
CREATE TABLE place_photos (
 photo_id BIGINT PRIMARY KEY, place_id BIGINT NOT NULL,
 uploaded_by BIGINT, object_key TEXT, thumbnail_key TEXT,
 status TEXT, created_at TIMESTAMPTZ
);
CREATE INDEX photos_by_place ON place_photos(place_id,created_at DESC,photo_id DESC);
CREATE TABLE place_rating_summary (
 place_id BIGINT PRIMARY KEY, rating_sum BIGINT NOT NULL,
 review_count BIGINT NOT NULL, star_counts BIGINT[],
 version BIGINT NOT NULL, updated_at TIMESTAMPTZ
);
```

Example: P101 Green Leaf Cafe, reviews R1/U1/5, R2/U2/4, R3/U3/3; summary sum=12, count=3, average=4.0. Photos PH1 and PH2 reference S3 objects. Add aliases, amenities, opening hours and outbox tables as required. If product permits one review per user per business, enforce unique(place_id,user_id) on the owning shard; otherwise omit that constraint.

## 6. Search document and indexes

```json
{
 "placeId":"P101", "regionId":"BLR", "name":"Green Leaf Cafe",
 "aliases":["Green Leaf"], "categories":["cafe","restaurant"],
 "description":"Quiet cafe with outdoor seating",
 "location":{"lat":12.9716,"lon":77.5946},
 "averageRating":4.0,"reviewCount":3,"priceLevel":2,
 "amenities":["wifi","parking"],"coverPhotoKey":"places/P101/photo1.jpg",
 "status":"ACTIVE","version":42
}
```

Map location as geo_point, categories/status as keyword, name/description as text, rating as numeric, placeId as keyword. Use edge n-gram or search_as_you_type fields for prefixes. Inverted index maps terms to document IDs; BKD spatial index prunes irrelevant geographical points. Numeric fields support rating filters. Search document contains enough fields for result cards without PostgreSQL hydration.

## 7. Adaptive Quadtree: concrete example

Use planar kilometers for the worked example, not raw latitude/longitude. A 20 x 20 km region contains 100K businesses. Split when a cell exceeds an illustrative 25K businesses. NW=10K, SW=5K, SE=15K, NE=70K; split NE into four children.

```mermaid
flowchart TD
 R[Root 100K] --> A[NW A 10K]
 R --> N[NE 70K]
 R --> B[SW B 5K]
 R --> C[SE C 15K]
 N --> D[NE-NW D 20K]
 N --> E[NE-NE E 15K]
 N --> F[NE-SW F 25K]
 N --> G[NE-SE G 10K]
```

| Cell | X bounds | Y bounds | Index |
|---|---|---|---|
| NW | 0–10 | 10–20 | places-A |
| SW | 0–10 | 0–10 | places-B |
| SE | 10–20 | 0–10 | places-C |
| NE-NW | 10–15 | 15–20 | places-D |
| NE-NE | 15–20 | 15–20 | places-E |
| NE-SW | 10–15 | 10–15 | places-F |
| NE-SE | 15–20 | 10–15 | places-G |

Use half-open bounds for unique write ownership (with explicit outer-boundary handling). Search intersections may include touching boundaries conservatively. Limit depth/minimum cell size to avoid endless splitting for identical coordinates. Production splits depend on bytes, QPS and latency, not just counts.

### What the directory stores

```json
{"cellId":"NE-SW","bounds":{"minX":10,"maxX":15,"minY":10,"maxY":15},"children":null,"indexNames":["places-F"],"businessCount":25000,"version":42}
```

Internal nodes store bounds and children. Leaves store index names or regional cluster/index identifiers, not business documents. Multiple leaves may share an index. An index may contain multiple primary shards, distributed by Elasticsearch's document routing. One server can host multiple shards; replicas serve reads. Avoid thousands of tiny indexes.

### Write example

| ID | Business | X | Y | Index |
|---|---|---:|---:|---|
| P101 | Pizza Corner | 8.5 | 12 | A |
| P102 | Burger House | 4 | 17 | A |
| P103 | Italian Kitchen | 11 | 12 | F |
| P104 | Pizza Palace | 12 | 13 | F |
| P105 | Coffee House | 17 | 17 | E |
| P106 | Pizza Express | 11 | 9 | C |
| P107 | Pizza Garden | 18 | 3 | C |
| P108 | Pizza World | 16 | 12 | G |

P104 is committed to PostgreSQL. CDC delivers the record to an indexing worker. Point lookup follows Root → NE → NE-SW and issues PUT /places-F/_doc/P104. Elasticsearch chooses the internal shard using its routing function (conceptually hash of document ID). Quadtree does not track physical nodes.

### Read example and JavaScript traversal

User (9,11), radius 3 km. Circle intersects A,B,C,F; D,E,G can be pruned. Search every intersecting cell, not only the user's cell. Find closest point on each rectangle and compare squared distance.

```javascript
function intersects(b, p, r) {
 const x = Math.max(b.minX, Math.min(p.x,b.maxX));
 const y = Math.max(b.minY, Math.min(p.y,b.maxY));
 return (p.x-x)**2 + (p.y-y)**2 <= r*r;
}
function findIndexes(node, p, r, out = new Set()) {
 if (!intersects(node.bounds,p,r)) return out;
 if (!node.children) {
   for (const name of node.indexNames) out.add(name);
 } else {
   for (const child of node.children) findIndexes(child,p,r,out);
 }
 return out;
}
```

For global coordinates use conservative geodesic bounds or appropriate spherical cells (H3/S2), handle antimeridian and poles, and retain exact distance filtering. Complexity depends on visited nodes; worst case visits all cells.

| Candidate | Distance | Result for pizza name search |
|---|---:|---|
| Pizza Corner | 1.12 km | Include |
| Burger House | 7.81 km | Exclude |
| Italian Kitchen | 2.24 km | Exclude by text |
| Pizza Palace | 3.61 km | Exclude by distance |
| Pizza Express | 2.83 km | Include |
| Pizza Garden | 12.04 km | Exclude by distance |

Final result: P101, P106. Index B has no sample businesses. Quadtree selects indexes even when they return no matches.

## 8. Elasticsearch distributed query

```mermaid
sequenceDiagram
 participant S as Search Service
 participant Q as Local Quadtree
 participant E as ES Coordinator
 participant A as Relevant shards
 S->>Q: Area lookup
 Q-->>S: A B C F
 S->>E: Multi-index search
 E->>A: Parallel query phase
 A-->>E: Local top K IDs and sort values
 E->>A: Fetch winning documents
 A-->>E: Business summaries
 E-->>S: Global results
```

Within one cluster use POST /places-A,places-B,places-C,places-F/_search. Actual latitude/longitude example (independent of planar example):

```json
{"size":20,"query":{"bool":{"must":[{"multi_match":{"query":"pizza","fields":["name^3","categories^2","description"]}}],"filter":[{"geo_distance":{"distance":"3km","location":{"lat":12.9716,"lon":77.5946}}},{"range":{"averageRating":{"gte":4}}},{"term":{"status":"ACTIVE"}}]}}}
```

Elasticsearch handles query and fetch phases, internal shard routing and merging. Local Top-K is sufficient for global Top-K when scores and tie-breakers are comparable. BM25 statistics may differ across shards; use common reranking or DFS query-then-fetch when appropriate. If personalized reranking happens after retrieval, overfetch candidates; this is approximate unless sufficient coverage is guaranteed. Across independent clusters use cross-cluster search or application-level merge.

Nearest K without radius: progressively expand 1,2,4 km until at least K matches found, provided all relevant cells searched and sorting strictly by distance. Alternatively traverse cells using a min heap of lower-bound distances, stopping when the next cell cannot beat the kth result. Relevance ranking does not have this simple stopping guarantee.

## 9. Directory persistence and resharding

Partition manager monitors density, index size and QPS. Persist versioned cell metadata in ZooKeeper if small; otherwise store snapshots in S3 and active version/URI in ZooKeeper. Search and indexing workers watch changes and load local immutable copies. No coordination-service call per request.

Split F when oversized: create F1–F4, backfill by new point ownership, replay CDC from a known cutoff, use versioned upserts and tombstones, validate coverage, coordinate writers and switch readers to version 43. Keep old index current during transition if rollback is required; drain old readers and PIT sessions before retirement. Avoid duplicate results during dual reads by place ID. A business moving cells requires insertion in new index and removal from old index with version-aware reconciliation. PostgreSQL shard splits are independent.

## 10. Database sharding and access patterns

Places: region then optional hash subshards. Reviews/photos/ratings: place ID within region, co-located where practical. Users: hash user ID because users travel and review globally. Directory maps stable place ID to region and DB shard; search result region is a routing hint. Each DB shard has primary and read replicas; replication scales reads, not primary writes. PostgreSQL native table partitioning alone does not distribute writes across servers.

Fetch business reviews using (place_id, created_at, review_id) index. Fetch user profiles by batching IDs across user shards and Redis; avoid N+1 calls. For user review history maintain a derived reviews_by_user table keyed by user ID with review ID, place ID, timestamp and version, updated through CDC. For very hot businesses, time buckets or write subshards can spread reviews but require merged pagination. Keep uniqueness/idempotency routing consistent.

## 11. Ratings and ranking

Maintain sum, count and five-star histogram, not repeated AVG scans. Example 450/100 becomes 455/101 = 4.505 after a five-star review. Edit 5→3 changes sum by -2, count unchanged; delete 3 changes sum by -3, count by -1. Count only eligible published reviews. Handle moderation transitions as add/remove contributions.

Small scale: update review and summary in same transaction. At scale choose asynchronous aggregation: review + outbox transaction → Debezium → Kafka keyed by place ID → Flink → versioned absolute summary → index update and cache invalidation. Aggregator stores last applied contribution/version per review; duplicate or older events ignored. For a newer event compute delta from stored contribution to new eligible state, not blindly from event oldRating. Checkpoint state and use idempotent versioned sinks. Reconcile periodically against authoritative reviews. For hot businesses use salted partial counters and merge absolute partial summaries; only introduce if measured contention.

Ranking combines normalized text relevance, proximity, popularity, quality, context. Bayesian rating `(v*R+m*C)/(v+m)` avoids overpromoting businesses with two perfect reviews. With C=3.8,m=20, 5 stars from 2 reviews yields 3.91; 4.8 from 2000 yields 4.79. Start with formula, later LightGBM trained on clicks and satisfaction with position-bias correction. Cold-start businesses receive baseline prior and exploration opportunities.

## 12. Pagination

Reviews use keyset pagination:

```sql
SELECT * FROM reviews WHERE place_id=101 AND status='PUBLISHED'
AND (created_at,review_id)<('2026-12-01T10:00:00Z',501)
ORDER BY created_at DESC,review_id DESC LIMIT 20;
```

Opaque signed cursor includes last timestamp/ID, place, sort and expiry. Search uses PIT + search_after and stable tie-breaker, with query/filter identity bound to cursor. Across independent clusters retain unconsumed candidates or advance each shard only past consumed results; never skip fetched but undisplayed hits. PIT expires; restart when needed. Review keyset alone is not a full snapshot under edits/deletes.

## 13. Caching and correctness

| Data | Key | Illustrative TTL |
|---|---|---|
| Place details | place:P101 | 30 min |
| Ratings | rating:P101 | 1–5 min |
| First reviews page | reviews:P101:latest:first | 1–5 min |
| User profile | user:U101 | 30 min |
| Photo metadata | photos:P101:first | 10 min |
| Autocomplete | suggest:v42:cell42:en:piz | 5 min |
| Nearby candidates | nearby:v42:cell42:pizza:3km:filters | 1–5 min |

Cache-aside, coalesce misses, jitter TTLs, local Caffeine for hot entities. For shared geo caches, cover the entire cell expanded by radius (or center radius plus maximum center-to-cell distance). Store sufficient candidate IDs, coordinates and ranking features; filter exact distance and rerank per user. A bounded Top-K at cell center is not a complete superset; fall back to ES for exact results or declare approximate retrieval. Include filters, language, index/routing version and relevant context in keys. Avoid shared personalized final results. Quadtree is already in RAM, so caching traversal is optional and usually low value.

CDC invalidates entity keys; use versions to prevent stale refill races. Search caches have short TTL because reverse mappings from place to every query are expensive. Urgent suppression applies on cache hits and search responses. Redis outage: bypass with rate limits, request coalescing and load shedding. CDN uses versioned photo keys.

## 14. Photos

Media service creates pending metadata and presigned S3 upload URL; client uploads directly. Completion verifies object ownership, size and checksum; workers strip sensitive EXIF, moderate, resize and generate thumbnails. Mark ready only after validation. Serve variants via CloudFront, lazy-load details. Delete or suppress metadata immediately when needed, invalidate CDN and reclaim objects asynchronously. Clean abandoned uploads.

## 15. Autocomplete and location context

Use Elasticsearch edge n-grams or search_as_you_type, aliases, fuzzy matching and multilingual normalization. Suggestions include business entities (place ID, address, category), categories and popular phrases. Regional bias for ordinary search, strict geo restriction for explicit nearby queries; explicit destination overrides current location. A global city/landmark directory helps route remote searches; expand if necessary. Client debounces, cancels obsolete requests and ignores out-of-order responses. No mandatory LLM per keystroke.

## 16. AI and moderation

Offline embeddings and LLM review summaries can extract subjective themes (quiet, service, vegetarian options) with provenance and review count. Distinguish review opinions from verified amenities. Hybrid text/vector retrieval with geo filters maps back to place ID. Recompute derived summaries when source reviews are removed. Detect fake reviews using account reputation, anomalous activity and moderation; avoid treating model output as conclusive proof. Enforce authorization for review edits and business management; rate-limit abuse and protect location history.

## 17. Latency and scaling

Illustrative 200 ms budget: network 50, gateway 5, Redis 3, directory 2, parallel ES 40, merge/rank 15, response 10, reserve 75. These are not measured p99 values. Debounce must fit budget if measured from keystroke. Monitor p95/p99, shard fan-out, cache hit rate, CDC lag, index freshness, review write latency, rating reconciliation errors. Start with ordinary ES geo queries; add regional indexes and adaptive routing when fan-out warrants complexity. Split large shards; add replicas for hot reads; isolate hot businesses and cache common queries.

## 18. Partitioning summary

| Component | Partition key |
|---|---|
| Place PostgreSQL | Region + optional hash place ID |
| Reviews/photos/ratings | Place ID within region |
| Users and user review view | User ID |
| ES | Geo index group + document ID routing |
| Quadtree | Adaptive geographical bounds |
| Kafka place/review updates | Place ID |
| Hot rating partial aggregation | Place ID + salt |
| Search activity | Session/event ID; aggregate query + region + bucket |
| Redis | Hash of entity or normalized query/cell/filter key |
| S3 | Place ID + photo ID |
| Semantic index | Region + place ID |

## 19. Failure handling and interview follow-ups

| Failure/question | Response |
|---|---|
| ES replica fails | Route to healthy replica; rebuild from source if necessary |
| DB primary fails | Controlled failover; define durability and replication policy |
| CDC delayed | Serve stale index within tolerance; monitor lag |
| Duplicate review event | Contribution/version deduplication |
| Rating drift | Reconcile against source reviews |
| Shard timeout | Retry within deadline or explicitly mark partial results |
| Business removed | Suppression independent of TTL, then index/cache cleanup |
| Millions of reviews | Place subshards/time buckets and merged cursors |
| Nearby search without radius | Progressive expansion or distance-bound heap |
| Travel-time sorting | Optional routing service for shortlisted candidates; not exact global ranking |
| PostGIS needed? | Only for authoritative spatial access patterns, not ordinary search |

## 20. Final mental model

Quadtree answers **which indexes**; Elasticsearch answers **which businesses**; PostgreSQL answers **what is authoritative**. Redis accelerates repeated reads; Kafka and Flink keep derived state current; S3/CDN serve media. This reuses the location search from the [Google Maps-like design](../maps-navigation-system/index.md) without road routing or traffic processing, adding review correctness and rating aggregation. Technology choices: PostgreSQL, optional PostGIS, Elasticsearch, Redis Cluster, Debezium, Kafka, Flink, S3, CloudFront, ZooKeeper, optional LightGBM and embeddings. Start simple and add distributed routing only when justified.

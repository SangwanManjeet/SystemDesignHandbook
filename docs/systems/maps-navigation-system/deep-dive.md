---
status: draft
title: Google Maps-like Navigation System — Interview Deep Dive
tags:
  - maps
  - routing
  - geospatial
  - traffic
---

# Google Maps-like Navigation System — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

This is an independently proposed Maps-like architecture, not a description of Google's proprietary implementation. Technologies, timings and capacity assumptions are illustrative.

## 1. Scope and requirements

Functional: map rendering and zoom, place/address search, autocomplete, nearby discovery, driving directions, alternative routes, live traffic, ETA, turn-by-turn navigation and rerouting. Walking, transit and full offline routing are extensions. Nonfunctional: global coverage, high read throughput, regional availability, low latency, privacy, eventual consistency for ordinary map/traffic updates and urgent handling of closures. Autocomplete target: 200 ms from last keystroke (illustrative).

## 2. Capacity estimation

Assume 10 million simultaneously reporting devices, each uploading a batch every 20 seconds: 500,000 batches/sec. At four samples per batch this is 2 million samples/sec; at 200 bytes/sample approximately 400 MB/sec or 34.56 TB/day before compression, protocol overhead and replication. Actual consent rates, sampling and retention determine storage. Assume 100 million directed edges and 32 bytes per compact edge record: 3.2 GB for those records alone, excluding vertices, geometry, turn states, overlays, profiles and replicas. Size regional servers from measured compiled snapshots, not this lower-bound estimate.

## 3. Architecture

```mermaid
flowchart TD
 C[Client GPS and GPU renderer] --> G[Gateway]
 G --> T[Tile service]
 T --> CDN[CloudFront]
 CDN --> S3[S3 tiles]
 G --> S[Search and autocomplete]
 S --> R[Redis]
 S --> ES[Elasticsearch]
 G --> Q[Route coordinator]
 Q --> GR[Regional graph replicas]
 Q --> ETA[ETA service]
 PG[PostgreSQL and PostGIS] --> TB[Tile builder]
 TB --> S3
 PG --> GB[Graph builder]
 GB --> GS[S3 graph snapshots]
 GS --> GR
 GB --> Z[ZooKeeper graph directory]
 Z --> Q
 PG --> CDC[Outbox and CDC]
 CDC --> ES
 C --> K[Kafka GPS batches]
 K --> MM[Map matching]
 MM --> KO[Kafka edge observations]
 KO --> F[Flink]
 F --> CA[Cassandra history]
 F --> R
 F --> U[Metric customization and distributor]
 U --> GR
 CA --> SP[Spark historical profiles]
 SP --> ETA
 ETA --> GR
```

Separate authoritative geographic data, compiled serving indexes, dynamic traffic metrics and evictable caches. Normal routing does not scan PostGIS or Cassandra.

## 4. APIs and client responsibilities

- `GET /tiles/{version}/{z}/{x}/{y}.pbf`: vector tile.
- `GET /traffic/tiles/{z}/{x}/{y}`: short-lived overlay.
- `POST /autocomplete`: input, locale, optional location bias/viewport, session token, limit.
- `GET /search?q=...`: text, category, radius, viewport and cursor.
- `GET /places/{placeId}`: verified entity details and access points.
- `POST /routes`: source, destination place ID or coordinates, travel mode, departure time, avoid-tolls preferences.
- `POST /telemetry/batches`: consented observations with batch/sample IDs.

Route response example:

```json
{"routeId":"R101","distanceMeters":18200,"durationSeconds":2400,"graphVersion":42,"metricVersion":482,"encodedPolyline":"...","steps":[{"instruction":"Turn left onto Main Road","distanceMeters":400}]}
```

Client renders tiles with GPU, caches/prefetches nearby and route-corridor tiles, fuses GPS and device sensors, tracks route progress, provides voice instructions and detects sustained deviations. It can update remaining ETA without full rerouting. Debounce autocomplete and discard out-of-order responses. Offline routing requires graph data; offline tiles alone cannot compute routes. Adapt sampling to battery and connectivity.

## 5. Vector tiles

At zoom z there are theoretically 4^z XYZ tiles. Store MVT protobuf geometry and attributes (roads, buildings, parks, labels) in S3 under `tiles/v42/14/11820/7632.pbf`. Generate tiles from PostGIS using distributed workers; simplify geometry by zoom and avoid materializing unnecessary empty tiles. CDN and client caches serve immutable versions. Traffic is a separate overlay, updated frequently without invalidating static tiles. Publish manifests or per-tile versions for incremental map changes.

## 6. Authoritative geographic schema

```sql
CREATE TABLE road_vertices (
 vertex_id BIGINT PRIMARY KEY, region_id BIGINT,
 location GEOMETRY(Point,4326)
);
CREATE INDEX vertex_geo ON road_vertices USING GIST(location);
CREATE TABLE road_edges (
 edge_id BIGINT PRIMARY KEY, from_vertex BIGINT, to_vertex BIGINT,
 region_id BIGINT, length_meters DOUBLE PRECISION,
 speed_limit_kmph INT, road_type TEXT, geometry GEOMETRY(LineString,4326)
);
CREATE INDEX edge_geo ON road_edges USING GIST(geometry);
CREATE TABLE turn_restrictions (
 from_edge BIGINT, via_vertex BIGINT, to_edge BIGINT,
 restriction_type TEXT, PRIMARY KEY(from_edge,via_vertex,to_edge)
);
CREATE TABLE places (
 place_id BIGINT PRIMARY KEY, name TEXT, category TEXT, address TEXT,
 city TEXT, country TEXT, postal_code TEXT,
 location GEOGRAPHY(Point,4326), h3_cell BIGINT,
 popularity_score DOUBLE PRECISION, status TEXT, updated_at TIMESTAMP
);
CREATE INDEX place_geo ON places USING GIST(location);
CREATE TABLE place_aliases (
 place_id BIGINT, alias TEXT, language TEXT,
 PRIMARY KEY(place_id,alias,language)
);
CREATE TABLE place_access_points (
 place_id BIGINT, access_id BIGINT, edge_id BIGINT,
 edge_offset DOUBLE PRECISION, access_type TEXT, vehicle_modes TEXT[],
 PRIMARY KEY(place_id,access_id)
);
```

Use global IDs and regional ownership; co-locate aliases and access points with place. A place-ID directory or region-encoded ID locates the owning shard. Cross-region roads need explicit ownership and boundary references. GiST supports spatial candidate retrieval; geography enables meter-based distance queries. H3 coarse cells help route queries, not replace exact distance checks. PostGIS sharding uses a region directory and primary/read replicas per shard; cross-boundary queries fan out and merge.

## 7. Location search and autocomplete

### Search index and access patterns

PostGIS is authoritative; CDC/outbox → Kafka keyed by place ID → idempotent versioned Elasticsearch updates. Denormalize aliases, categories and address fields. Example document (illustrative):

```json
{"placeId":"P101","name":"Kempegowda International Airport","aliases":["Bangalore Airport","Bengaluru Airport","BLR Airport"],"category":"airport","city":"Bengaluru","location":{"lat":13.1986,"lon":77.7066},"popularityScore":0.98,"status":"ACTIVE"}
```

Inverted index example: `bengaluru → [P1,P2,P3]`, `airport → [P1,P4,P5]`. Intersect for strict matches, or use BM25 and field boosts for flexible retrieval. Name and alias matches outrank description matches. For nearby coffee shops, combine category and geo filter:

```json
{"query":{"bool":{"must":[{"match":{"category":"coffee shop"}}],"filter":[{"geo_distance":{"distance":"2km","location":{"lat":12.9716,"lon":77.5946}}}]}}}
```

Elasticsearch geo_point uses spatial indexing (BKD). H3 helps select regional shards and cache keys. PostGIS handles authoritative spatial operations. Geocoding resolves address to coordinates; reverse geocoding finds nearby address features. A coordinate query can bypass text retrieval.

### Autocomplete index

Unlike general typeahead, candidates are verified entities, not just popular phrases. Edge n-grams index token prefixes `be, ben, beng, ... bengaluru`. Use a normal search analyzer at query time, aliases and multi-token prefix matching; `search_as_you_type` is another option. FST completion suggester or regional compressed Trie is an alternative for dedicated high-throughput serving. Global node-level Top-K alone is insufficient because proximity matters.

`banglore air` can match Bangalore Airport through fuzzy matching and prefix retrieval. Levenshtein automata efficiently find nearby dictionary terms rather than calculating edit distance against every document. Limit edits for short terms, prioritize exact matches, cap expansions. Normalize abbreviations (`Rd`), alternate names, transliterations and local languages. Deduplicate aliases by place ID.

### Ranking and geography

Score combines normalized text relevance, distance decay, prominence, popularity, query intent, data quality and personal context. Use explicit city in query over current-location bias; `Eiffel Tower Paris` must not be restricted to Bengaluru. A nearby radius is a hard constraint only when requested. LightGBM can rerank bounded candidates; train on impressions, selections and successful navigation with position-bias correction. Search activity aggregation is separate from place creation.

### Sharding

Use region-level Elasticsearch indexes, then hash place ID across shards inside each region. Local searches contact relevant regional shards; a global index of cities, landmarks and airports resolves explicit distant intent. Expand search to additional regions when needed; global landmarks alone cannot guarantee exhaustive worldwide search. Nearby radius crossing region boundaries queries all intersecting regions. Each shard returns candidates; coordinator merges and reranks. Use consistent score calibration and overfetch for reranking.

### Request flow

```mermaid
sequenceDiagram
 participant C as Client
 participant A as Autocomplete
 participant R as Redis
 participant E as Elasticsearch
 C->>A: banglore air, locale, location bias
 A->>R: Shared prefix and cell candidates
 alt Cache miss
 A->>E: Regional and global prefix/fuzzy retrieval
 E-->>A: Candidate place IDs and features
 A->>R: Cache shared candidates
 end
 A->>A: Deduplicate, rerank, validate
 A-->>C: Place ID, name, address, category
```

Client selects P101, calls place details, and passes the place ID or selected entrance to routing. Avoid repeating ambiguous text search. A mall or airport center may be inaccessible by car; choose appropriate entrance and road offset. Display address/category/distance to prevent selecting the wrong branch. Do not silently replace a destination with a low-confidence correction.

### Pagination and freshness

For full search, use Elasticsearch PIT plus search_after with deterministic tie-breaker; cursor contains query fingerprint, PIT reference, last sort tuple and expiry. If merging separate regional indexes, retain per-region consumed positions or buffered unreturned candidates; never advance past discarded hits. Autocomplete returns a small fixed list, no pagination. CDC updates place index and invalidates details; prefix caches use short TTL/versioning. Urgent closed/deleted place suppression applies even on cache hits. Index refresh is eventual; authoritative details validate selection.

### AI

Offline models generate validated aliases, transliterations, review attributes and embeddings. Natural-language search such as quiet cafe with Wi-Fi combines structured filters and vector retrieval keyed by place ID. Never invent places or coordinates. No mandatory generative model per keystroke. Optional bounded query understanding for complex full searches.

## 8. Routing graph representation

Directed edges distinguish opposite traffic directions. Example A→B 500m, B→A 500m, B→C 800m; weights differ by direction. Include turn restrictions, vehicle access and turn penalties; edge-based state or incoming-edge-aware search enforces legal turns. Snap source/destination to valid directed road positions, accounting for heading and partial-edge costs.

Compile graph from PostGIS into compact CSR arrays: vertex offsets `[0,2,5,...]`, destination IDs, edge IDs, geometry references, static attributes and separate dynamic weight arrays. Persist binary snapshots in S3; load or mmap on local SSD/RAM. A graph database is not required; millions of local graph operations are cheaper than remote traversal. Regional replicas host multiple logical routing cells. ZooKeeper tracks assignments, versions and readiness.

## 9. Hierarchical shortest path

Dijkstra minimizes accumulated nonnegative cost. A* prioritizes `g+h`; straight-line distance divided by a valid maximum speed can be an admissible time heuristic. For long routes use Multi-Level Dijkstra-style overlays. Contraction Hierarchies is an alternative; customizable variants also support changing metrics.

```mermaid
flowchart LR
 subgraph A[Source cell]
 S[Source] --> A1[Boundary A1]
 S --> A2[Boundary A2]
 end
 subgraph B[Intermediate cell]
 B1[Boundary B1] -->|Shortcut| B2[Boundary B2]
 end
 subgraph C[Destination cell]
 C1[Boundary C1] --> D[Destination]
 end
 A1 --> B1
 A2 --> B1
 B2 --> C1
```

Partition to minimize cross-cell edges and balance size. Precompute directed boundary-to-boundary shortest paths restricted to the cell, including path witnesses for unpacking. For 1,000 internal vertices and four boundaries, boundary matrix has at most 16 entries versus one million internal pairs. Internal-to-boundary precomputation costs O(VB); not required in our design. Local search at source/destination connects to all relevant exits; overlay search selects optimal combination, then unpack shortcuts. Include same-cell routes and routes leaving/reentering cells where appropriate. Turn-aware boundary states are required for exactness. Physical regional shards differ from logical cells; replicated high-level overlay coordinates cross-region routes without RPC per edge.

## 10. Traffic collection and map matching

Client samples GPS, speed, heading, accuracy and time every few seconds and uploads batches every 15–30 seconds (illustrative). Session ID is short-lived; batch/sample IDs support deduplication. Raw coordinates can reveal identity even without account ID. Consent, limited retention, encryption, access controls and contributor thresholds are necessary. On-device matching can reduce raw collection but linked edge traces remain sensitive.

Map matching converts noisy GPS points to likely directed road paths. Nearby candidate roads come from a spatial index; HMM emission probability uses distance/accuracy/heading, transition probability uses connectivity and plausible travel distance; Viterbi selects the most likely sequence. Parallel highway/service road cannot reliably be distinguished by nearest point alone. Output:

```json
{"observationId":"O101","edgeId":101,"distanceMeters":500,"travelTimeSeconds":60,"confidence":0.95,"graphVersion":42,"timestamp":1796878260}
```

Prefer reliable traversal time over isolated speed. Reject implausible observations, account for partial traversal and avoid treating all stationary vehicles as congestion.

## 11. Kafka and Flink aggregation

```mermaid
flowchart LR
 A[GPS batches] --> K[Kafka keyed by session]
 K --> M[Map match workers]
 M --> O[Kafka keyed by directed edge]
 O --> F[Flink event-time windows]
 F --> H[Cassandra history]
 F --> R[Redis latest state]
 F --> U[Graph metric updates]
```

Session partitioning preserves trajectory locality; edge partitioning combines different drivers. Salt extremely hot edge keys for partial aggregation and merge sufficient statistics or quantile sketches. Use event-time watermarks, deduplication, checkpoints and late-event corrections. Windows: 1 min sudden changes, 5 min current estimate, 15 min smoothing. Example 500m traversal times 60,50,75,65,600 sec: median 65 sec; 600 sec may be a stop or genuine congestion, so inspect confidence and other evidence rather than blindly discard. Median is a robust baseline, not necessarily expected travel time. For sparse roads blend historical and live estimates with confidence, freshness and distinct contributors. No samples → historical profile. Probe count is not total traffic density; sampling bias must be modeled separately.

## 12. Traffic storage

```sql
CREATE TABLE traffic_by_edge_day (
 edge_id bigint, day date, bucket_start timestamp,
 sample_count int, estimated_speed double,
 travel_time_seconds double, confidence double,
 PRIMARY KEY ((edge_id,day),bucket_start)
) WITH CLUSTERING ORDER BY (bucket_start DESC);
CREATE TABLE historical_traffic_profile (
 edge_id bigint, day_of_week int, time_slot int,
 typical_speed double, typical_travel_time double,
 PRIMARY KEY ((edge_id,day_of_week),time_slot)
);
```

Example edge 101 at 09:00: 45s, 09:05: 60s, 09:10: 90s, 09:15: 180s. Upsert complete bucket aggregates, not increments; prevent stale retries overwriting corrections using controlled writer ordering/versioning. Spark computes historical time-of-week profiles; store/load regional profile snapshots for routing. Redis key `traffic:v42:edge:101` value `{travelTimeSeconds:120,confidence:0.91,sequence:482,updatedAt:1796878200}`. TTL/freshness check falls back to historical profile. Durable aggregate stream/checkpoints and snapshots support recovery; Redis is not the only source of current state.

## 13. Dynamic weights and shortcut customization

Example boundary A→X→B costs 3+3=6 min; A→Y→B costs 5+4=9 min. If A→X becomes 10 min, the old path costs 13 min and new shortcut uses Y at 9 min. Updating only the old shortcut cost is wrong. Weight decreases on previously unused roads can also change the optimum.

Mark affected cells dirty, batch edge updates, recompute boundary matrices and propagate to parent overlays. Publish coherent metric version with matching base weights and shortcut witnesses. Graph version changes for topology/restrictions; metric version for traffic. A regional distributor fans out updates to every replica; one Kafka consumer group across replicas would load-balance, not broadcast. Reject stale sequences, detect gaps, replay or reload snapshot. Urgent closure invalidates affected overlays or forces detailed search; validate routes against closure state. Warm new graph versions before atomic switch, retain old versions for active navigation and rollback.

## 14. ETA and future traffic

Baseline ETA sums edge traversal times and turn delays. For 500m at 15 km/h, travel time is 120 seconds. For a long journey, evaluate roads at predicted arrival time, not only departure-time traffic. LightGBM predicts segment/route travel time from historical profiles, live speed, road type, time, weather, incidents and connected roads. Generate regional future predictions periodically rather than infer for each visited edge. GNN can model congestion propagation as an extension. Train on observed traversal times and evaluate error by region, horizon and road type.

Static MLD metric snapshots are a practical first design. For time-dependent routing, use compatible time-dependent overlays or retrieve multiple static candidates and rescore with future profiles (approximate, not guaranteed optimal). Exact time-dependent Dijkstra requires FIFO travel-time functions or an appropriate alternative algorithm. Fastest path differs from shortest distance: 10km at 15km/h = 40 min; 15km at 60km/h = 15 min. Avoid tolls and mode restrictions modify objective/feasible edges.

## 15. End-to-end routing request

```mermaid
sequenceDiagram
 participant C as Client
 participant Q as Coordinator
 participant P as Place service
 participant R as Routing replica
 participant E as ETA service
 C->>Q: Source, destination place ID, preferences
 Q->>P: Resolve destination entrance
 Q->>R: Snapped endpoints and metric version
 R->>R: Local and overlay search, unpack path
 R-->>Q: Edge sequence and geometry
 Q->>E: Predict route travel time
 E-->>Q: ETA
 Q-->>C: Polyline, steps, ETA and versions
```

Coordinator may reuse cached route candidates after validating restrictions and rescoring; recompute when optimality matters. Client follows instructions locally and reroutes after sustained deviation or meaningful traffic changes.

## 16. Caching strategy

| Data | Key / location | Illustrative lifetime |
|---|---|---|
| Vector tiles | version/z/x/y, CDN + client | days/weeks |
| Traffic overlay | region/z/x/y/time, CDN | 30–60 sec |
| Place details | place:P101, Redis | 10–60 min |
| Autocomplete | version:locale:cell:prefix, Redis | 1–5 min |
| Nearby candidates | cell:category:filters, Redis | 1–5 min |
| Geocoding | normalized address + locale/context, Redis | hours/days |
| Current traffic | graphVersion:edgeId, Redis | 1–5 min |
| Route candidates | graphVersion:snapped endpoints:mode:preferences | 30–120 sec |
| Graph/profile arrays | regional server RAM | version-based |
| Current route | client | journey duration |

Cache shared candidates rather than personalized responses. Include explicit region, filters and viewport semantics where relevant; rerank using exact location and apply exact radius. Prefix extension can filter previous suggestions provisionally but cannot replace fresh retrieval (Top-K truncation). Use local Caffeine cache, request coalescing and TTL jitter for hot keys. Cache route geometry/edge sequences, not permanent optimality; validate closures and refresh ETA. Snapped endpoint keys must account for direction and offsets or adjust endpoints safely. Never query Redis per visited graph edge. Compiled graph is a serving index, not LRU cache.

## 17. Partitioning summary

| Component | Strategy |
|---|---|
| Tiles and S3 | version + z/x/y |
| PostGIS | region/coarse spatial cells |
| Places/aliases | region ownership + global place ID |
| Elasticsearch | region then hash place ID |
| Global location index | hash entity ID, replicas |
| Place CDC | place ID |
| GPS Kafka | short-lived session |
| Edge observations | directed edge ID, salt hot edges |
| Flink state | directed edge ID |
| Cassandra history | edge ID + day |
| Historical profiles | edge ID + day of week |
| Graph | region + nested logical graph cells |
| Metric distribution | owning graph shard, broadcast to replicas |
| Redis | hash of complete cache key |
| Personal history | user ID |

## 18. Reliability and security

| Failure | Handling |
|---|---|
| Tile origin unavailable | CDN cached tiles; retry missing tiles |
| Redis unavailable | Bypass with overload protection |
| Search shard fails | Replica, bounded partial results or retry |
| Routing replica fails | Route to healthy replica with compatible versions |
| Traffic stream delayed | Historical weights with freshness indicator |
| Metric update gap | Replay or reload coherent snapshot |
| Graph snapshot corrupt | Checksum verification, retain previous version |
| Closure arrives | Urgent suppression/invalidation, detailed fallback |
| GPS inaccurate | Confidence-aware map matching, avoid single-sample reroute |
| Duplicate telemetry | Event IDs and bounded dedup state |
| Stale place update | Versioned idempotent indexing |

Protect telemetry and personal searches; minimize retention, use consent and restricted access. Monitor p99 latency, cache hit rates, graph version lag, dirty-cell backlog, traffic freshness, ETA error, map-match confidence, search selection success and reroute frequency.

## 19. Latency and technology choices

Autocomplete illustrative budget: debounce 50ms, network 50, gateway 5, Redis 3, Elasticsearch 30, ranking 15, rendering 7, reserve 40 = 200ms. Not measured performance. Use deadlines, bounded fuzzy expansion and regional routing. Routing latency depends on distance, graph size and algorithm; benchmark separately.

Chosen stack: PostgreSQL/PostGIS + H3, Elasticsearch, MVT, S3/CloudFront, custom CSR/MLD routing service (OSRM/Valhalla-inspired), Kafka, Flink, Cassandra, Spark, Redis/Caffeine, ZooKeeper, gRPC, LightGBM and client SQLite/files. Evaluate existing routing engines before building custom infrastructure.

## 20. Interview follow-ups

- Why not Neo4j? Local compact graph operations avoid remote per-edge calls.
- Why not precompute every route? Quadratic storage and expensive dynamic updates.
- How do all replicas receive traffic? Explicit fan-out or independent replay subscriptions, not one shared consumer group.
- Why not global autocomplete Top-K? Geographic intent changes candidate relevance.
- Why return place IDs? Disambiguation and verified navigation entrances.
- How to detect incidents? Sustained anomalies across independent observations plus verified reports; avoid treating one stopped vehicle as proof.
- How to avoid rerouting everyone onto one road? Model feedback and capacity; use route diversity and hysteresis. Detailed optimization remains an extension.
- How to generate alternatives? Candidate paths with overlap penalties or constrained alternative-path algorithms; exact strategy remains open.
- How to support transit? Time-dependent schedules and transfers require a multimodal model; outside core driving scope.

## 21. Final mental model

Rendering, discovery, routing, traffic and ETA are separate workloads. PostGIS owns geographic truth; Elasticsearch and in-memory graph are compiled read models. Kafka/Flink convert movement observations into directed-edge metrics; hierarchical routing consumes coherent versions. Client handles rendering and local navigation. AI improves prediction and discovery without replacing deterministic routing or verified location data.

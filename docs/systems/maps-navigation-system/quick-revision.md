---
status: draft
title: Google Maps-like Navigation System — Quick Revision
tags:
  - maps
  - routing
  - geospatial
---

# Google Maps-like Navigation System — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## Requirements

Render interactive maps, search places and addresses, autocomplete with typo tolerance, calculate routes and alternatives, navigate, estimate ETA and display live traffic. Target high availability and low latency (illustrative autocomplete target: 200 ms). Traffic can be eventually consistent; closures require urgent handling.

## Architecture

```mermaid
flowchart TD
 C[Mobile client] --> G[API gateway]
 G --> T[Tile service and CDN]
 G --> S[Search and autocomplete]
 G --> R[Route coordinator]
 T --> O[S3 vector tiles]
 S --> RC[Redis]
 S --> E[Elasticsearch text and geo index]
 R --> GR[Regional in-memory routing graph]
 R --> ETA[ETA prediction]
 P[PostgreSQL and PostGIS] --> B[Tile and graph builders]
 B --> O
 B --> GS[S3 graph snapshots]
 GS --> GR
 P --> CDC[CDC and Kafka]
 CDC --> E
 C --> K[Kafka GPS telemetry]
 K --> M[Map matching]
 M --> F[Flink edge aggregation]
 F --> H[Cassandra traffic history]
 F --> RC
 F --> W[Metric customization and distribution]
 W --> GR
 H --> ETA
```

## Five subsystems

| Subsystem | Technology and responsibility |
|---|---|
| Map rendering | PostGIS → MVT tile builder → S3 → CloudFront → client GPU |
| Place discovery | Elasticsearch text, prefix and geo indexes; PostGIS source of truth |
| Routing | Compact directed graph in RAM; Multi-Level Dijkstra (MLD), A* |
| Traffic | Kafka → map matching → Flink → Cassandra and current weights |
| ETA | Historical profiles + live traffic + LightGBM predictions |

## Client and tiles

XYZ tile key `(version,z,x,y)`; each zoom subdivides a tile into four. Vector tiles contain geometry and attributes, not rendered pixels. Cache and prefetch tiles along the route. Separate short-lived traffic overlays from static tiles. Client tracks GPS, heading, route progress and turn instructions locally; reroute after sustained deviation, not every GPS sample. Offline navigation requires downloaded routing data as well as tiles.

## Location search and autocomplete

PostGIS stores place ID, name, aliases, address, category, coordinates and access points. CDC indexes denormalized documents in Elasticsearch. Inverted index finds text candidates; BKD geo index filters radius; H3 helps route to regional shards. Rank text match, proximity, prominence, popularity and context. Explicit destination city overrides current-location bias. Hard radius only for explicit nearby constraints.

Autocomplete uses edge n-grams or `search_as_you_type`, aliases, multilingual normalization and bounded fuzzy matching. Example `banglore air` → Bangalore Airport → verified place ID. Display address/category to distinguish branches. Return IDs, not just phrases; resolve selected place to a navigable entrance. Regional candidate retrieval plus global landmark index avoids globally popular but irrelevant suggestions. No mandatory LLM per keystroke.

## Routing

Directed edges store length, road type, geometry and travel time; turn restrictions require incoming-edge-aware state. Compile PostGIS data into CSR adjacency arrays and persist versioned binary snapshots in S3. Routing replicas load regional graphs locally; no Redis/DB lookup per visited edge.

Partition graph into cells with boundary vertices. Precompute boundary-to-boundary shortest costs and path reconstruction data. Query source cell → overlay → destination cell, considering multiple exits and same-cell alternatives. Logical routing cells are not necessarily physical servers. Cross-region routing uses higher-level overlays.

## Live traffic and ETA

GPS batches → Kafka keyed by short-lived session → HMM/Viterbi map matching → observations keyed by directed edge → Flink windows. Use traversal times, confidence, deduplication, event-time watermarks and robust aggregation. Sparse roads fall back to historical time-of-week profiles. GPS traces remain sensitive even without user IDs.

Cassandra history key `(edge_id,day)`, clustering `bucket_start`; profile key `(edge_id,day_of_week)`, clustering `time_slot`. Redis stores latest traffic state; distribute versioned updates to every routing replica. Mark affected cells dirty, recompute boundary shortcuts and propagate to parent overlays. Publish coherent metric versions; urgent closures bypass stale shortcuts.

ETA sums predicted traversal times at expected arrival times on edges, including turn delays. LightGBM can predict future traffic; GNN is optional. Static MLD weights are a baseline; exact time-dependent routing needs compatible algorithms and FIFO assumptions.

## Partitioning and caching

| Component | Partition/key or cache strategy |
|---|---|
| PostGIS | Geographic region; global IDs and boundary ownership |
| Elasticsearch | Region then hash place ID; global landmark index |
| Autocomplete cache | Prefix + H3 cell + language + index version; 1–5 min |
| Place details | Place ID; 10–60 min, invalidate on change |
| GPS Kafka | Session ID |
| Road observations | Directed edge ID; salt hot keys if needed |
| Cassandra | Edge ID + day or day of week |
| Graph | Geographic shard with nested logical cells |
| Graph updates | Owning shard; fan out to all replicas |
| Static tiles | CDN/client, versioned, days/weeks |
| Traffic overlay | CDN, 30–60 sec |
| Route candidates | Snapped endpoints + preferences + graph version; short TTL |

Cached routes must be checked for closures and rescored; fresh ETA does not prove optimality. Graph RAM is a compiled serving index, not an evictable cache.

## Interview trade-offs

- PostGIS is authoritative; Elasticsearch and routing graphs are derived indexes.
- Graph database is not necessary for fast routing; local graph traversal avoids network hops.
- Precompute boundary shortcuts, not every source-destination pair.
- Traffic weight changes can change shortcut paths, not just their cost.
- Replicate hot shards, split oversized shards; keep previous snapshots for recovery.
- Use AI for semantic place discovery, aliases and traffic prediction, never invented places or coordinates.

**Mental model:** Find the exact place → resolve road access point → search hierarchical graph using fresh traffic metrics → predict ETA → navigate locally with periodic updates.

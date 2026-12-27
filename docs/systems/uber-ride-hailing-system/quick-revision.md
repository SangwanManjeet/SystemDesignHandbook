---
status: draft
title: Uber-like Ride-Hailing System — Quick Revision
tags:
  - geospatial
  - matching
  - payments
---

# Uber-like Ride-Hailing System — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## Requirements

Nearby drivers, destination autocomplete, fare and ETA quote, booking, matching, acceptance, pickup, live tracking, completion, payment and notifications. Target fast discovery and matching within seconds where supply exists. Location is eventually consistent; assignment and financial records require strong correctness.

## Architecture

```mermaid
flowchart TD
 D[Driver app] --> G[Location gateway] --> K[Kafka]
 K --> L[Location processor] --> R[Redis GEO and heartbeat]
 K --> C[Cassandra telemetry]
 K --> W[Tracking service] --> WS[WebSocket gateway]
 U[Rider app] --> A[API gateway]
 A --> M[Matching service]
 A --> Q[Pricing and routing]
 Q --> MAP[Maps and route matrix provider]
 M --> R
 M --> Q
 M --> O[Offer reservation in Redis]
 O --> P[Regional PostgreSQL: trips and offers]
 P -->|Outbox CDC| E[Kafka domain events]
 E --> N[Notifications]
 N --> WS
 N --> PUSH[FCM and APNs]
 E --> F[Flink supply and demand]
 F --> S[Redis surge state]
 S --> Q
 E --> PAY[Payment service and ledger]
 PAY --> PSP[Payment provider]
 E --> H[Cassandra trip history]
 WS --> U
 WS --> D
```

## Scale assumptions

2M online drivers / 4 seconds = 500K GPS events/sec; 150 bytes/event = 75 MB/s or 6.48 TB/day at constant concurrency. 20M trips/day = 231 trips/sec average. Separate telemetry from transactional writes.

## Live location and H3

H3 is a library, not a distributed database. Calculate cell IDs and neighbors locally. Use resolution 8 for discovery (average 0.737 km²), resolution 7 for surge (5.16 km²). Only active cells have Redis keys. Redis hashes cell keys to slots; neighboring cells can reside on different nodes. Hot cells can use driver-hash buckets.

| Redis key | Value / purpose |
|---|---|
| `geo:available:{C1}` | GEO sorted set: driver ID → encoded coordinates |
| `heartbeat:available:{C1}` | Sorted set: driver ID → last seen timestamp |
| `membership:{C1}` | Membership version / tombstone metadata |
| `driver:location:{D1}` | Latest coordinates, cell, session epoch, sequence, last seen |
| `driver:status:{D1}` | Versioned availability projection |
| `driver:offer:{D1}` | Offer token with TTL |
| `driver:cooldown:{D1}` | Rejection cooldown |

GEO score is not distance to rider. Use `GEOSEARCH ... FROMLONLAT ... BYRADIUS ... ASC COUNT ... WITHDIST`. Query cells covering radius in parallel, merge, deduplicate, validate latest location/status, overfetch if needed. Rank shortlisted drivers by road pickup ETA, not just straight-line distance.

### Movement and expiry

Same cell: atomically update GEO and heartbeat with Lua (same hash tag). Cross-cell: version latest location, add new membership, conditionally delete old membership; retry/reconcile. Cross-slot Lua is impossible. Reject old session/sequence updates and prevent delayed deletes from removing newer memberships. GPS must not overwrite business availability.

No per-member GEO TTL. Cleanup workers query heartbeat scores older than 20 seconds every 5 seconds, atomically remove stale GEO and heartbeat entries in bounded Lua batches. Maintain active-cell registry. Matching rejects stale candidates immediately, even before cleanup. Latest location key TTL e.g. 60 seconds. Recover Redis from replicas, compacted Kafka latest-state topic, fresh GPS and PostgreSQL availability; reject stale recovered data.

## Matching and assignment

1. Persist ride request and quote in PostgreSQL, enqueue via outbox.
2. Retrieve nearby drivers; filter freshness, eligibility and availability.
3. Calculate pickup ETA via route matrix; rank or batch-optimize.
4. Atomically check driver status and acquire Redis offer token (`SET NX PX`, e.g. 10 seconds) using driver-scoped Lua. One pending offer per driver; cooldown and rate limits prevent bombardment.
5. Persist offer with expiry and outbox; notify driver. Retry delivery only while valid.
6. On acceptance, PostgreSQL transaction validates offer, conditionally reserves AVAILABLE driver and assigns MATCHING trip. Roll back if either update fails. Enforce one active trip per driver; idempotent acceptance.
7. Withdraw competing offers; remove assigned driver from GEO via versioned event. Release offer token only if it matches.

At concerts, queue pending riders and batch-match geographically using weighted bipartite matching. Example R1→D1=2, R1→D2=3, R2→D1=3, R2→D2=20 minutes: greedy costs 22, optimized costs 6. Reservations still required across matching partitions.

## Trip state and storage

REQUESTED → MATCHING → ASSIGNED → PICKING_UP → ARRIVED → IN_PROGRESS → COMPLETED. Cancellation and no-driver-found are guarded transitions. Payment state is independent.

PostgreSQL regional primary stores trips, driver availability, offers, outbox; co-locate for atomic assignment. Stable dispatch ownership is independent of H3 movement. Cross-region transfer requires fencing. Keep authoritative completed trips for adjustments; Cassandra read models by rider/month and driver/month. GPS history by driver/day; S3 limited-retention archive.

## ETA, pricing and payments

Start with Google Maps/other provider for places, route matrix and navigation; at scale consider OSRM/Valhalla and internal ETA models. 20M trips × 20 candidates = 400M ETA elements/day. Provider licensing and limits matter. Flink aggregates supply/demand by cell; Redis serves smoothed surge multiplier. Persist quote ID, pricing version, expiry and accepted terms.

Payment service uses separate PostgreSQL: payment intents, attempts, append-only double-entry ledger. Authorize if supported, capture final fare, reconcile signed webhooks. Retry ambiguous capture with same provider idempotency key; do not blindly recharge. ₹500 example: debit processor receivable ₹500, credit driver payable ₹400, commission ₹100. Payout is a separate idempotent workflow. Refunds use compensating entries.

## Partitioning and caching

| Component | Partition / cache key |
|---|---|
| Kafka GPS | Driver ID |
| Redis GEO / heartbeat | H3 cell + optional bucket |
| Redis driver state / offers | Driver ID |
| PostgreSQL assignment | Dispatch region |
| Profiles | User or driver ID hash |
| Kafka trip events | Trip ID |
| Matching queue | Dispatch region / zone |
| Flink surge | Coarse H3 cell |
| Cassandra history | Driver/day or rider/month or trip ID |
| Payments | Payment/trip ID; ledger accounting entity |
| WebSocket routing | User ID |

Cache map display candidates 2–5s (not authoritative matching), profiles minutes, surge 30–60s, quotes until expiry, route candidates briefly if licensing permits. Revalidate route and ETA. WebSockets for active tracking; FCM/APNs for offline alerts; reconnect fetches current state. Notifications are not authoritative.

## Interview takeaways

- H3 finds keys; Redis GEO finds drivers; PostgreSQL decides ownership.
- Separate cell-based atomic cleanup from driver-based atomic offer reservations.
- Redis reservation limits spam, not final assignment correctness.
- Durable matching deadlines, retries, leases and outbox survive crashes.
- Payment correctness needs external idempotency and reconciliation, not ACID alone.
- GPS privacy, spoofing detection, authorization and retention are essential.

All numbers and technology choices are illustrative, not Uber production facts.

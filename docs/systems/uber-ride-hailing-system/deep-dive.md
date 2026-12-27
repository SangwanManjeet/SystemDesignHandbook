---
status: draft
title: Uber-like Ride-Hailing System — Interview Deep Dive
tags:
  - geospatial
  - h3
  - redis
  - matching
  - payments
---

# Uber-like Ride-Hailing System — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

## 1. Scope and requirements

Design an independent global ride-hailing system: show nearby cars, search destination, quote fare and ETA, request ride, match driver, accept, navigate to pickup, confirm start, track trip, finish, charge and pay driver. Exclude pooled rides and scheduled rides initially. Prioritize availability and low latency for discovery, strong consistency for exclusive assignments and money, and privacy for telemetry. Illustrative targets: discovery p99 200 ms, dispatch within seconds when supply exists; GPS freshness threshold 20s. No guarantee of a match when supply is absent.

## 2. Architecture

```mermaid
flowchart TD
 D[Driver app] --> LG[Regional location gateway] --> K[Kafka GPS by driver]
 K --> LP[Location processor] --> R[Redis GEO and driver state]
 K --> CH[Cassandra telemetry and S3 archive]
 K --> TR[Tracking fanout] --> WS[WebSocket gateway]
 U[Rider app] --> API[API gateway]
 API --> PS[Places and routing adapter] --> MAP[External maps or internal routing]
 API --> PR[Pricing service] --> PS
 API --> TS[Trip service] --> PG[Regional PostgreSQL]
 PG -->|Outbox CDC| E[Kafka domain events]
 E --> MQ[Regional matching workflow]
 MQ --> M[Matching workers]
 M --> R
 M --> PS
 M --> OR[Redis offer reservation]
 OR --> TS
 E --> N[Notification service] --> WS
 N --> PUSH[FCM and APNs]
 E --> LP
 E --> F[Flink supply and demand]
 K --> F
 F --> SR[Redis surge] --> PR
 E --> PAY[Payment service] --> PSP[Payment provider]
 PAY --> LED[PostgreSQL financial ledger]
 E --> HIST[Cassandra trip read models]
 WS --> U
 WS --> D
```

## 3. Capacity and APIs

Assume 2M concurrent online drivers, GPS every 4 seconds, 150 bytes/event, 20M trips/day. 500K events/sec, 43.2B/day, 75 MB/s, 6.48 TB/day raw. Trip creation averages 231/sec, with regional peaks. Three Redis logical mutations per GPS event imply up to 1.5M mutations/sec before replication and movement overhead. At 1 KiB per driver, 2M latest records and associated index overhead assumption gives 2.048 GB primary data; measure actual memory and provision headroom. Throughput is the bigger constraint.

| API | Purpose |
|---|---|
| POST /driver/location | Authenticated GPS sample or batch |
| GET /nearby | Approximate display cars |
| GET /places/suggest | Destination autocomplete |
| POST /quotes | Pickup, destination, vehicle type → quote |
| POST /trips | Quote ID and idempotency key → trip |
| POST /offers/{id}/accept | Authenticated driver acceptance |
| POST /trips/{id}/arrive | Guarded transition |
| POST /trips/{id}/start | Pickup confirmation |
| POST /trips/{id}/complete | Finish and initiate billing |
| GET /trips/{id} | Authoritative snapshot for reconnect |

## 4. H3 versus Quadtree

The [Yelp-like design](../yelp-local-business-search/index.md) uses adaptive Quadtree routing for relatively static businesses. Uber can use fixed H3 cells for moving drivers. H3 is a mathematical indexing library; no global tree needs loading or persistence. Every service can calculate any cell and neighbors locally. H3 resolution 8 averages 0.737 km²; resolution 7 averages 5.16 km²; resolution 9 averages 0.105 km². Use 8 for discovery and 7 for pricing initially. Parent relationships are logical; geographic containment is approximate across resolutions. H3 does not eliminate movement between cells.

```javascript
import { latLngToCell, gridDisk, cellToParent } from 'h3-js';
const cell = latLngToCell(12.9716, 77.5946, 8);
const neighbors = gridDisk(cell, 1);
const pricingCell = cellToParent(cell, 7);
```

A ring is not a guaranteed metric-radius cover. For strict radius queries choose a conservative covering set (including intersecting boundary cells), then exact distance filter. Progressive rings are useful for approximate candidate retrieval.

## 5. Redis data layout and sharding

| Key | Structure / fields |
|---|---|
| `geo:available:{C101}` | GEO sorted set, driver ID → 52-bit coordinate encoding |
| `heartbeat:available:{C101}` | ZSET, driver ID → last accepted observation time |
| `membership:{C101}` | Hash, driver ID → membership version and deletion fence |
| `driver:location:{D101}` | Coordinates, cell, epoch, sequence, observedAt, receivedAt; TTL |
| `driver:status:{D101}` | AVAILABLE/RESERVED/ON_TRIP/OFFLINE, business version |
| `driver:offer:{D101}` | Unique token, TTL |
| `driver:cooldown:{D101}` | TTL |
| `driver:ratelimit:{D101}` | Token bucket |
| `driver:trip:{D101}` | Active trip projection |

Redis Cluster routes hash tags using CRC16 modulo 16384. Cell GEO, heartbeat and membership keys share a slot; driver-scoped keys share another slot. No cross-slot atomic Lua. Example C101 and C104 on shard 1, C102 on shard 2, C103 on shard 3. Neighboring cells need not share nodes. Each node hosts many keys. For hot airports use `geo:available:{C101:0}` and matching heartbeat/membership keys; bucket = hash(driverId) modulo bucketCount. Search all buckets; version bucket configuration during migration.

```redis
GEOADD geo:available:{C101} 77.5946 12.9716 D101
ZADD heartbeat:available:{C101} 100004 D101
GEOSEARCH geo:available:{C101} FROMLONLAT 77.5940 12.9710 BYRADIUS 2 km ASC COUNT 50 WITHDIST WITHCOORD
```

GEO score encodes longitude and latitude, not rider distance. Redis uses geospatial score ranges and distance checks. Heartbeat uses a separate timestamp score. No member-level TTL on GEO or ordinary ZSET.

## 6. Ingestion and movement correctness

Driver sends authenticated event `{driverId, sessionEpoch, sequence, eventId, lat, lon, accuracy, heading, speed, observedAt}` every four seconds. Gateway validates coordinates, session and plausibility, records receipt time and publishes Kafka keyed by driver ID. Processor rejects older epochs/sequences and implausibly stale observations; receipt time alone must not make old GPS fresh. GPS updates never overwrite authoritative availability. Separate consumers persist telemetry, track trips and aggregate supply.

Same cell: update coordinates, heartbeat and membership version atomically with a bounded Lua script. Driver-level latest record is independently updated using compare-and-set. Cross-cell example D101 v482 in C101 → v483 in C102: persist latest accepted location and durable processing intent, add C102 membership, conditionally remove C101 membership only if not newer than the old version. Commit consumer progress after operations complete or durable retry is recorded. Replays must repair unfinished operations even if latest record already contains v483. Retain old membership version fences/tombstones long enough to reject delayed adds; reconcile periodically. If driver returns to C101 at v484, delayed v482 removal must not delete v484. Temporary duplicates/omissions are acceptable; candidate validation uses latest location and business status.

```mermaid
sequenceDiagram
 participant P as Location processor
 participant D as Driver slot
 participant A as Old cell slot
 participant B as New cell slot
 P->>D: CAS latest location v483
 P->>B: Add GEO and heartbeat v483
 P->>A: Remove membership only if version is at most 482
 Note over P,A: Retry incomplete steps, no cross-slot transaction
```

## 7. Stale cleanup

Freshness 20s, cleanup every 5s, latest record TTL 60s (illustrative). Driver last seen at 10:00:08 becomes ineligible at 10:00:28; cleanup may remove at 10:00:30. Matching rejects immediately regardless of physical cleanup. Cleanup workers own active cells via partition assignment; registry maintained from cell activity, periodically reconciled with Redis scans. Avoid scanning every theoretical H3 cell. Bound each script to e.g. 100 members. Atomic check and removal prevents a fresh heartbeat arriving between stale detection and deletion.

```lua
-- KEYS: GEO, heartbeat (same cell hash tag)
-- ARGV: cutoff, batch size
local stale = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
for _, id in ipairs(stale) do
  redis.call('ZREM', KEYS[1], id)
  redis.call('ZREM', KEYS[2], id)
end
return stale
```

This teaching script omits membership tombstone maintenance; production script preserves version fences. Use server-controlled time and consistent freshness semantics. Offline/assigned events remove GEO membership using business version; late GPS must not reintroduce occupied drivers. Reconciliation repairs projection races. Busy drivers still report locations for tracking, not discovery.

## 8. Recovery and telemetry storage

H3 grid is defined by library. Kafka accepted events are durable within retention; compacted `driver.locations.latest` keyed by driver ID provides latest accepted location (compaction asynchronous). PostgreSQL owns business availability. Redis is a derived serving index, not the assignment authority. Restore replica or replay latest-state snapshot plus subsequent events; combine with authoritative availability and reject stale locations. Fresh GPS helps repopulate; do not assume every driver reconnects within four seconds. No full Cassandra history scan required. Fence stale processors during failover.

```sql
CREATE TABLE driver_location_history (
 driver_id text, day date, event_time timestamp, session_epoch bigint,
 sequence bigint, lat double, lon double,
 PRIMARY KEY ((driver_id, day), event_time, session_epoch, sequence)
) WITH CLUSTERING ORDER BY (event_time DESC, session_epoch DESC, sequence DESC);
CREATE TABLE location_history_by_trip (
 trip_id text, event_time timestamp, session_epoch bigint, sequence bigint,
 lat double, lon double,
 PRIMARY KEY ((trip_id), event_time, session_epoch, sequence)
);
```

21,600 samples/day per continuously online driver. Use retention, compression and S3 archive only when justified. Trip trajectory supports disputes and safety; limit access.

## 9. Nearby search and ETA ranking

Compute conservative H3 cover; issue GEOSEARCH per cell/bucket concurrently, grouped by Redis node. Merge by driver ID, batch hydrate driver-scoped state, verify freshness, current coordinates, eligibility and exact radius. Overfetch because stale candidates may consume local limits. For exact nearest K, refill as needed; approximate shortlist is acceptable for matching if measured. Display cars may be approximate and cached briefly; matching requires fresh data. Never expose arbitrary precise driver locations publicly.

Driver A 0.5 km away across river may take 12 min; driver B 1.2 km away may take 4 min. Shortlist by straight-line distance then use many-to-one route matrix. Score combines pickup ETA, acceptance probability, idle time, vehicle eligibility and fairness. Avoid expensive routing for every driver.

## 10. Matching, offers and notification bombardment

Independent requests can all see the same AVAILABLE driver. Checking status alone is a check-then-act race. Use driver-scoped Redis Lua to check status, freshness, cooldown and rate limit and atomically acquire offer token. Simplified reservation:

```lua
-- KEYS: status, offer (same driver hash tag)
if redis.call('GET', KEYS[1]) ~= 'AVAILABLE' then return 0 end
if redis.call('SET', KEYS[2], ARGV[1], 'NX', 'PX', ARGV[2]) then return 1 end
return 0
```

Production script also checks location age, cooldown and token bucket. Token expiry e.g. 10–15s. Release only if token matches:

```lua
if redis.call('GET', KEYS[1]) == ARGV[1] then
 return redis.call('DEL', KEYS[1])
end
return 0
```

Redis is best-effort dispatch coordination; failover can lose reservations. For a strict one-live-offer guarantee persist an exclusive active-offer record per driver in PostgreSQL, expire/replace it under row lock, and validate token before notification. Client replaces expired offers and deduplicates offer IDs. Durable expiry is authoritative, not Redis TTL. Persist offer and outbox before notifying. If reservation acquired but worker crashes before persistence, TTL releases it. If offer persisted but notification fails, retry only while valid. Delayed notification must not create an assignment.

Sequential offers are simple but slow (three 10s timeouts); small batches reduce latency but may require withdrawing competing offers. One pending offer per driver, cooldown 3–5s and illustrative 5 offers/min cap. At a concert with 1000 riders and 100 drivers, avoid 10,000 independent offers; queue riders, prioritize waiting time and batch-match. Use regional matching zones covering several cells, with cross-zone reservation arbitration.

### Batch matching example

| Pickup minutes | D1 | D2 | D3 |
|---|---:|---:|---:|
| R1 | 2 | 3 | 8 |
| R2 | 3 | 15 | 10 |
| R3 | 7 | 6 | 2 |

Greedy R1-D1, R2-D2, R3-D3 costs 19; optimal R1-D2, R2-D1, R3-D3 costs 8. Use Hungarian algorithm or sparse min-cost flow with unmatched penalties, fairness and deadlines. Short batching windows trade latency for marketplace efficiency. Remaining riders stay pending until supply, cancellation or deadline.

## 11. Durable matching workflow

Trip creation writes MATCHING state and outbox in one transaction. Kafka triggers matching workers; durable job stores trip ID, attempt, nextAttemptAt, deadline, leaseOwner, leaseUntil, fencing token. Worker claims conditionally; uses Redis deadline ZSET as acceleration, not authority. On timeout or rejection, expire offer transactionally, release matching token and schedule next attempt. Reconcile due jobs from indexed PostgreSQL state after crashes. No endless retries; terminal NO_DRIVER_FOUND or CANCELLED. Validate worker fence and trip state before creating offers. Kafka offsets alone are not workflow state.

## 12. PostgreSQL schema and assignment

Regional database co-locates trips, availability, offers and outbox. Profiles can be independently hash-sharded. Example SQL (simplified):

```sql
CREATE TABLE trips (
 trip_id bigint PRIMARY KEY, rider_id bigint NOT NULL, driver_id bigint,
 region_id bigint NOT NULL, status text NOT NULL, quote_id bigint,
 pickup_lat double precision, pickup_lon double precision,
 dropoff_lat double precision, dropoff_lon double precision,
 final_fare_minor bigint, currency char(3), version bigint DEFAULT 0,
 requested_at timestamptz, completed_at timestamptz
);
CREATE TABLE driver_availability (
 driver_id bigint PRIMARY KEY, status text NOT NULL,
 active_trip_id bigint, ownership_epoch bigint NOT NULL, version bigint DEFAULT 0
);
CREATE TABLE ride_offers (
 offer_id bigint PRIMARY KEY, trip_id bigint NOT NULL REFERENCES trips,
 driver_id bigint NOT NULL, status text NOT NULL, expires_at timestamptz NOT NULL,
 token text UNIQUE NOT NULL
);
CREATE UNIQUE INDEX one_active_trip_per_driver ON trips(driver_id)
 WHERE status IN ('ASSIGNED','PICKING_UP','ARRIVED','IN_PROGRESS');
CREATE INDEX offers_by_trip ON ride_offers(trip_id,status);
CREATE INDEX offers_due ON ride_offers(expires_at) WHERE status='PENDING';
```

Acceptance transaction: lock relevant trip, driver and offer rows in consistent order; verify authenticated driver, matching trip, pending unexpired offer, current ownership epoch and available driver. Conditional updates:

```sql
UPDATE driver_availability SET status='RESERVED', active_trip_id=501,
 version=version+1 WHERE driver_id=101 AND status='AVAILABLE';
UPDATE trips SET driver_id=101,status='ASSIGNED',version=version+1
 WHERE trip_id=501 AND status='MATCHING' AND driver_id IS NULL;
```

Both must affect one row or roll back. Mark winning offer accepted, withdraw others and insert outbox in same transaction. Idempotent repeated acceptance returns committed result. Cancellation uses same trip locking and transition rules. Unique index is defense in depth within shard, not global uniqueness across servers. Rider booking idempotency and optional one-active-trip constraint require authoritative rider ownership as well.

```mermaid
stateDiagram-v2
 [*] --> REQUESTED
 REQUESTED --> MATCHING
 MATCHING --> ASSIGNED
 MATCHING --> NO_DRIVER_FOUND
 MATCHING --> CANCELLED
 ASSIGNED --> PICKING_UP
 PICKING_UP --> ARRIVED
 ARRIVED --> IN_PROGRESS
 IN_PROGRESS --> COMPLETED
 ASSIGNED --> CANCELLED
 PICKING_UP --> CANCELLED
 ARRIVED --> CANCELLED
```

Driver transitions OFFLINE → AVAILABLE → RESERVED → PICKING_UP → ON_TRIP → AVAILABLE. OFFER_PENDING is temporary dispatch state. Trip completion releases driver transactionally; payment settlement independent.

## 13. Regional ownership and history

Shard assignment by stable dispatch region, not H3 cell or independently hashed trip/driver IDs. Primary and read replicas per region; writes use primary. A driver crossing a cell does not move database ownership. Cross-region handoff: stop old offers, ensure no active assignment, fence old owner with epoch, transfer state and activate new owner through strongly consistent ownership directory. Fail closed during ambiguous ownership. Trips crossing cities retain original owner. For a very large region requiring multiple write shards, use a distributed transactional database or explicit reservation protocol; ordinary local ACID no longer suffices. Keep authoritative completed trips for refunds/support; archive by policy. Cassandra read models:

```sql
CREATE TABLE trips_by_rider (
 rider_id text, month text, completed_at timestamp, trip_id text,
 driver_id text, fare_minor bigint, currency text,
 PRIMARY KEY ((rider_id,month),completed_at,trip_id)
) WITH CLUSTERING ORDER BY (completed_at DESC,trip_id DESC);
CREATE TABLE trips_by_driver (
 driver_id text, month text, completed_at timestamp, trip_id text,
 fare_minor bigint, currency text,
 PRIMARY KEY ((driver_id,month),completed_at,trip_id)
) WITH CLUSTERING ORDER BY (completed_at DESC,trip_id DESC);
```

Use cursor containing month, completed_at and trip_id; traverse older months as needed. Versioned CDC projections handle adjustments; read authoritative record for disputes.

## 14. Tracking and notifications

Kafka GPS → tracking consumer → driver-to-trip mapping → authorized rider channel → WebSocket gateway. Connection directory maps user ID to gateway; reconnect fetches trip snapshot and latest GPS, ignores old sequences. Coalesce location updates under backpressure; durable trip events must not be silently dropped. Push FCM/APNs for background offers, assignment, arrival, cancellation and receipts. Outbox event IDs and recipient IDs support deduplication. Check offer validity before sending/displaying. Notifications are hints, not authoritative state. Restrict precise tracking to authorized participants and terminate subscription on trip end.

## 15. Maps, ETA and navigation

Reuse the [Google Maps-like design](../maps-navigation-system/index.md) conceptually but buy initially: Maps SDK, Places autocomplete, geocoding, Routes/route matrix, navigation SDK. Resolve destination to place ID and access point. Pickup ETA differs from destination ETA. Use route matrix for shortlisted drivers; 20M trips × 20 candidates = 400M origin-destination elements/day, excluding retries. Matrix reduces calls but may be billed per element. At scale consider licensed/open map data, OSRM/Valhalla, regional in-memory graph and traffic-aware routing; LightGBM for ride-specific pickup delays, GNN optional. Do not assume external map data may be cached or copied indefinitely. Driver app tracks progress locally; reroute on sustained deviation or meaningful traffic change, not every GPS sample.

## 16. Pricing and surge

Illustrative fare `(50 + 12*km + 2*minutes)*surge + 20`; 12km, 30min, 1.2x = ₹324.80. Quote contains ID, rider, route, vehicle, pricing version, expiry, amount in minor units and adjustment rules. Persist accepted quote in trip transaction. Redis quote cache is not sole authority. Final fare uses agreed policy, validated trip distance/time and tolls. Missing GPS: reconstruct from reliable observations and route, flag uncertainty/disputes rather than invent distance.

Flink maintains latest per-driver availability/cell state and event-time demand windows. Repartition by coarse H3 cell; decrement old cell/increment new on transitions, deduplicate by version, expire stale supply, reconcile absolute counts. Do not count every heartbeat as a new driver. Demand rate and available driver stock have different units; estimate service capacity, acceptance and predicted supply. Smooth/cap surge and apply regulatory constraints. Publish versioned Redis pricing state every 30–60s illustratively. ML can forecast demand, acceptance, cancellation and ETA; LLM optional for support with authorized context, not dispatch critical path.

## 17. Payments and ledger

Separate Payment Service and PostgreSQL. Card authorization before booking if supported; capture final fare after completion. UPI/cash/wallet flows differ. Trip completion does not imply successful payment. Payment intent unique by trip for initial collection; separate adjustments/refunds and attempts. Store integer minor units and currency. Tokenize payment methods via provider; do not store raw card details.

```sql
CREATE TABLE payments (
 payment_id bigint PRIMARY KEY, trip_id bigint UNIQUE NOT NULL,
 amount_minor bigint NOT NULL, currency char(3) NOT NULL,
 status text NOT NULL, provider_payment_id text UNIQUE
);
CREATE TABLE payment_attempts (
 attempt_id bigint PRIMARY KEY, payment_id bigint REFERENCES payments,
 operation text NOT NULL, idempotency_key text UNIQUE NOT NULL,
 status text NOT NULL, provider_reference text
);
CREATE TABLE ledger_entries (
 journal_id bigint, line_no int, account_id text NOT NULL,
 currency char(3) NOT NULL, debit_minor bigint NOT NULL,
 credit_minor bigint NOT NULL, PRIMARY KEY(journal_id,line_no)
);
```

Ledger journal header should enforce unique business operation; write all balanced lines in one transaction, enforce nonnegative amounts and balance per currency. Example ₹500 collected: debit processor receivable 500, credit driver payable 400 and platform commission 100 (tax/fees omitted). Driver payout is separate: debit payable, credit cash/clearing. Refunds and adjustments use compensating journals.

```mermaid
sequenceDiagram
 participant T as Trip service
 participant P as Payment service
 participant X as Provider
 participant L as Ledger
 T->>P: TripCompleted via outbox
 P->>P: Persist intent and stable capture key
 P->>X: Capture with idempotency key
 X-->>P: Success or ambiguous timeout
 P->>X: Query or retry same key if safe
 X-->>P: Confirmed outcome or signed webhook
 P->>L: Atomic status and balanced journal
```

If provider charges but service crashes, retry same logical operation key within provider guarantee, query status and reconcile settlement. Never create a fresh charge merely because response was lost. Verify webhook signatures, deduplicate events and handle out-of-order states. If unresolved beyond idempotency retention, reconcile/manual review before retry. Failed payment becomes outstanding balance workflow. Payouts similarly idempotent. ACID cannot include external provider call.

## 18. Caching and partitioning summary

| Component | Key / policy |
|---|---|
| GPS Kafka | driver ID |
| GEO and heartbeat | H3 cell + optional driver bucket |
| Latest GPS and offers | driver ID; location TTL 60s, freshness 20s |
| UI nearby candidates | cell + vehicle, 2–5s; approximate |
| Profiles | user/driver ID, minutes |
| Trip database | dispatch region; primary for assignment |
| Trip Kafka | trip ID |
| Matching jobs | dispatch region/zone, due time index |
| Cassandra telemetry | driver/day, trip ID |
| Cassandra history | rider/month, driver/month |
| Surge | coarse H3 cell, 30–60s |
| Quotes | quote ID, validity period |
| Route candidates | snapped endpoints, mode, graph version; short TTL if permitted |
| Payment | payment/trip ID; ledger accounting entity |
| WebSockets | user ID |
| Notifications | recipient ID |
| S3 | region/date or trip archive prefix |

Cache active trip snapshots with event-driven invalidation; never use cached status as final assignment authority. Map tiles via CDN/client cache subject to license. Redis failure: throttle discovery, recover fresh projections; do not fall back to scanning all historical telemetry.

## 19. Failure handling and interview follow-ups

| Scenario | Response |
|---|---|
| GPS out of order | Session epoch and sequence fencing |
| Driver stops reporting | Freshness filter plus atomic heartbeat cleanup |
| Cross-cell partial update | Durable retry, versioned membership, reconciliation |
| Two matchers notify same driver | Offer reservation, durable exclusive offer if strict |
| Two drivers accept one trip | Conditional transaction |
| One driver accepts two trips | Driver reservation and unique active assignment |
| Rider cancels during accept | Same trip row serialization |
| Matcher crashes | Durable job lease, fencing and retry |
| Redis failover | Rebuild from Kafka/fresh GPS and authoritative status |
| Region outage | Fenced ownership failover; no dual active primaries |
| WebSocket disconnect | Reconnect and snapshot |
| Provider timeout | Idempotent retry/status reconciliation |
| GPS spoofing | Plausibility checks, device/session validation, anomaly detection |

Monitor location lag, stale memberships, Redis hot slots, candidate recall, pickup ETA error, matching wait, offers/driver, cancellation, assignment conflicts, payment reconciliation discrepancies and notification latency. Encrypt data, enforce consent and retention, restrict access to exact location and payment information. Use audit logs and safety workflows. No public precise driver tracking.

## 20. Interview recap and trade-offs

Start with regional PostgreSQL, Redis GEO, Kafka and external mapping provider. Add H3 routing and hot-cell buckets as load grows, then batch matching, internal ETA models and Cassandra read models. H3 does not store drivers; Redis does. GEO index is eventually consistent; offer reservation reduces contention; PostgreSQL enforces exclusive ownership. Payments need durable idempotent workflows and ledger reconciliation. Scheduled rides, pooled routing, multi-region transactional implementation and detailed fraud models remain extensions. All thresholds and capacity assumptions are illustrative. This is not a description of actual Uber infrastructure.

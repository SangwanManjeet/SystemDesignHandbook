---
status: draft
title: WhatsApp-like Messaging System — Interview Deep Dive
tags:
  - messaging
  - websockets
  - encryption
---

# WhatsApp-like Messaging System — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

> Proposed interview architecture, not verified production internals. Numbers are illustrative.

## Architecture

```mermaid
flowchart TD
 A[Alice client / SQLite] --> W[Ingress WebSocket]
 W --> M[Message Service]
 M --> SQL[(Sharded MySQL primary)]
 SQL --> O[Transactional outbox / CDC]
 O --> K[Kafka recovery and group fan-out]
 M -->|After commit| D[Delivery Service]
 K --> D
 D --> MB[(Cassandra device mailbox)]
 D --> R[(Redis connection registry)]
 D --> B[Recipient WebSocket]
 B --> C[Bob client / SQLite]
 C -->|Device ACK| B
 B --> D
 A --> AS[Asset Service]
 AS --> S[(Encrypted object storage / CDN)]
 A --> KD[Public Key Directory]
```

The direct RPC is a fast path, not a substitute for durable recovery. S3 is an illustrative object storage choice.

## Core architecture

Client -> WebSocket server -> Message Service -> sharded MySQL primary (transactional acceptance) -> Delivery Service -> recipient WebSocket -> client. Outbox -> CDC/Kafka provides recovery and group fan-out. Cassandra device mailboxes; Redis connection registry; Asset Service/object storage/CDN; Key Directory; client SQLite and encryption. Native WhatsApp transport and exact internals not verified.

### Connection management and routing cache

WebSocket servers own local device_id -> actual socket maps. Stateless registry service backed by sharded Redis stores user_id, device_id, server_id, connection_id, session_epoch, lease. Device-level mappings support linked devices. Redis hash slots distribute load. Example 200M devices * 200 bytes = 40 GB raw, 120 GB with three copies; 100k connections/server implies 2,000 servers, excluding overhead.

The remote routing cache belongs to Delivery Service, not WebSocket servers, because Delivery Service routes both direct and group messages. Message Service receives no recipient server mapping. Alternative WS-to-WS fast path would use WS local remote cache. Example Caffeine cache 100k entries, 30s TTL. Cache miss -> Redis lookup; stale route -> invalidate, refresh, bounded retry. No global broadcast of every mapping change; targeted invalidation optional. Session epoch prevents old disconnect deleting new route: delete only if epoch matches. Leases/heartbeats clean failed servers. Routing is not durability.

### Direct message acceptance and payloads

Alice sends Bob in CHAT1. Client persists local outbox, generates stable client_message_id CM_A4, encrypts per recipient device. Illustrative frame:

```json
{"type":"SEND_MESSAGE","request_id":"REQ901","payload":{"conversation_id":"CHAT1","client_message_id":"CM_A4","recipient_id":"Bob","encrypted_envelopes":[{"recipient_device_id":"Bob_D1","ratchet_header":"...","ciphertext":"enc_f6..."}]}}
```

WS attaches authenticated sender Alice, sender_device_id Alice_D1, ingress server and connection ID; forwards RPC to Message Service. Message Service validates membership/device scope, routes by conversation_id, deduplicates, generates server message ID, assigns sequence, persists ciphertext and outbox. Server cannot decrypt. ACK after durable commit:

```json
{"type":"MESSAGE_ACCEPTED","client_message_id":"CM_A4","message_id":"M106","conversation_id":"CHAT1","sequence_number":6,"status":"ACCEPTED"}
```

Delivery Service ensures pending record, looks up Bob route, sends target device, connection ID, epoch, delivery ID and message envelope (message ID, conversation, sequence, sender/device, ratchet header, ciphertext). Recipient WS checks socket and forwards NEW_MESSAGE. Bob authenticates/decrypts, persists locally, deduplicates, orders and ACKs delivery_id/message_id/conversation_id/sequence. Sender acceptance and recipient delivery ACK independent.

### Three core tables and sample records

conversation_state(conversation_id PK, last_sequence, membership_version): CHAT1=5, CHAT2=12, G100=50. Each conversation independent.
messages(PK conversation_id, sequence_number; message_id, sender_id, sender_device_id, ciphertext, created_at, membership_version). Direct multi-device envelopes may be separate.
message_idempotency(PK conversation_id, sender_device_id, client_message_id; message_id, sequence_number, created_at).

| Conversation | Seq | Message | Sender | Client ID | Ciphertext |
|---|---:|---|---|---|---|
| CHAT1 | 1 | M101 | Alice | CM_A1 | enc_a1 |
| CHAT1 | 2 | M102 | Bob | CM_B1 | enc_b2 |
| CHAT1 | 3 | M103 | Alice | CM_A2 | enc_c3 |
| CHAT1 | 4 | M104 | Bob | CM_B2 | enc_d4 |
| CHAT1 | 5 | M105 | Alice | CM_A3 | enc_e5 |
| CHAT1 | 6 | M106 | Alice | CM_A4 | enc_f6 |

Transaction: SELECT conversation_state FOR UPDATE; check idempotency; validate membership; increment counter; insert message, idempotency and outbox; COMMIT. Same conversation serializes on row lock, different conversations run concurrently. Rollback also rolls back counter. Redis INCR alone risks gaps if message persistence fails. Conversation shard leader means primary DB for many conversations, not one server per chat. Shard all authoritative tables by conversation_id (directory/virtual shards/Vitess possible). Failover must preserve acknowledged commits and fence old primary; async replication alone insufficient.

Client ID identifies logical retry; server ID identifies accepted message; sequence orders conversation. Client-generated globally unique ID could replace separate server ID, but this design keeps both. Retry CM_A4 returns M106/6 without increment or duplicate. Idempotency records remain after ciphertext deletion for supported retry window (illustrative 30 days). Ciphertext must be stored until delivery/expiry, even though server cannot read it. Counter remains after payload cleanup; MAX(sequence) on retained messages is insufficient.

### Offline delivery and client

pending_messages_by_device: Cassandra PK ((device_id,time_bucket),delivery_id), conversation_id, message_id, sequence_number, payload_reference or ciphertext. Maintain pending state for online users too until device ACK. Kafka is not offline mailbox. Illustrative 30-day undelivered retention. Payload deletion only after required deliveries or expiry and completed fan-out. Client SQLite stores chat history and outgoing outbox; reconnect uploads pending sends and downloads pending incoming messages. Mailbox cursor tracks sync across chats, conversation sequence orders within chat. Buffer out-of-order arrivals; request gaps; skip/control metadata for expired/deleted/ineligible messages. Client handles encryption, key state, compression, media upload/download, heartbeats, reconnect, notifications, retries and deduplication. Stable client IDs on retries. Pending clock -> server accepted single tick -> delivered double grey -> read double blue (UI aggregates device state).

### Direct delivery latency

Kafka-only path adds CDC, batching, scheduling and lag. Direct RPC after commit is faster but crash before RPC can strand delivery. Preferred hybrid: commit message + outbox, immediate RPC to Delivery Service, CDC/Kafka recovery independently. Both paths share deterministic delivery identity and durable state; skip ACKed deliveries, optional short leases for in-flight attempts, client deduplication. At-least-once transport, effectively-once creation/display. Group fan-out usually asynchronous. No actual latency benchmarks established.

### Group metadata and IDs

Common conversations table (conversation_id, type DIRECT/GROUP, name, created_by); conversation_members PK(conversation_id,user_id), role,status,joined_at,join_sequence,leave_sequence. Group G100 contains Alice(admin), Bob, Charlie, David. Shard authoritative metadata/membership by group/conversation ID; users by user_id. Cassandra groups_by_user keyed by user_id maintained via Kafka projection. Illustrative group cap 1,024, not verified current. UUIDv7 or Snowflake-style IDs for uniqueness; no global sequencer required. Snowflake layout 1 sign/41 timestamp/10 worker/12 sequence bits, handle worker allocation and clock rollback.

### Group message flow and records

Same three core tables. Alice sends {conversation_id:G100, client_message_id:CM_A10, membership_version:4, encryption_header:..., ciphertext:enc_group_abc...}. Validate membership/version, lock G100 counter, assign seq 51 and M501, commit message/idempotency/outbox with recipient snapshot. One shared ciphertext with sender-key encryption; separate key distribution envelopes as needed. Outbox event EV501 GroupMessageAccepted contains G100/M501/51/sender/version/recipient IDs Bob,Charlie,David. Kafka key G100. Fan-out creates per-device delivery records and mailbox references.

| Message | Device | Status |
|---|---|---|
| M501 | Bob_D1 | DELIVERED |
| M501 | Charlie_D1 | PENDING |
| M501 | David_D1 | DELIVERED |

message_deliveries PK(conversation_id,message_id,recipient_device_id), status, delivered_at, read_at. Query by message for receipts; mailbox query by device for pending messages. Charlie offline retains M501 reference and shared payload. Subsequent M502/52 Bob, M503/53 David, M504/54 Alice; Charlie gets all four on reconnect in sequence. Summary expected ACKs=3, received=2, pending=1; idempotent state transition and coordinated aggregation prevent duplicate ACK count. Cleanup after all required ACKs/expiry. Group ticks aggregate members. Fan-out must be durably completed before payload cleanup.

Membership race: seq54 message at version4; seq55 David removed/version5; seq56 message excludes David. Capture membership snapshot/version at acceptance rather than query current membership later. Coordinate changes and acceptance; send control events/skip metadata for membership sequence slots. Rotate sender keys on removal.

### Kafka group scaling

No topic per chat group. Shared group-message-events keyed by group_id; direct-message-events keyed by conversation_id; delivery-tasks keyed by recipient_device_id; receipt and membership topics as appropriate. Separate topics have no cross-topic order. Many groups share partitions; consumer groups unrelated to chat groups. One active consumer per partition per consumer group, one consumer may own multiple partitions. Example 100k events/sec / (2k per consumer * .7 utilization) = 72 consumers and at least 72 partitions, ignoring skew/fan-out. Partition expansion may remap keys; use controlled migration or sequence-aware processing. Kafka append order is not authoritative conversation order; ordered outbox or sequence-aware consumers. Order once, distribute in parallel. Hot group sequencer remains serialization point; parallelize recipient delivery. Batch registry lookups and group RPCs by target WS server; send shared ciphertext once per server with recipient device/epoch list.

### Asset Service and retention

Client compresses, generates random media key, encrypts, obtains presigned URL, uploads ciphertext to blob storage, sends media descriptor (asset ID/download reference/key/hash/type/size) inside E2EE message. Recipient decrypts descriptor, downloads ciphertext via CDN, verifies/decrypts locally. Server never needs media key.

Content-addressable hash index: assets_by_hash(ciphertext_hash PK, asset_id,status,expires_at); assets_by_id(asset_id PK, object_key, hash,size,status,created_at,expires_at,reference_count). Distributed KV/Cassandra point lookup routed by hash, not scan billions. 10B * 100 bytes = 1 TB raw, 3 TB replicated. Concurrent duplicate uploads use conditional reservation/lease, UPLOADING -> READY. Exact hash matches identical bytes only. Independent random encryption of same plaintext yields different ciphertext; plaintext hash leaks equality/known-file information. Avoid global plaintext dedup; reuse identical encrypted assets for retries/forwarding where policy permits.

Message ACK does not mean media downloaded. Independent asset lifecycle: incomplete upload 24h, unattached 24–48h, undelivered references protected for pending lifetime, downloadable delivered media illustrative 30–90 days. Actual policy not verified. GC mark DELETING, disable hash reuse, delete blob, remove metadata/index or temporary tombstone. Conditional operations prevent reuse/deletion race; idempotent cleanup. Hash index lives while blob reusable, not forever. Reference tracking under E2EE requires opaque asset metadata or independent TTL, with privacy trade-off.

### End-to-end encryption

Signal-style conceptual protocol, not exact current WhatsApp wire specification. Devices generate identity key pair, signed prekey, one-time prekeys; private keys stay local, public bundles uploaded to Key Directory. Sender fetches recipient public bundle even if offline, verifies signed prekey, derives shared secret via authenticated key agreement (traditional X3DH example), sends encrypted first message plus setup metadata; recipient derives matching secret with private keys. Diffie–Hellman concept: (g^b)^a=(g^a)^b. Double Ratchet evolves message keys and refreshes DH secrets, providing forward secrecy and post-compromise recovery under protocol assumptions. Safety numbers/key transparency help prevent key substitution. TLS also protects transport. Server sees routing metadata, not plaintext.

Group Sender Keys: each sending device distributes sender-key state through pairwise encrypted sessions to authorized devices, then encrypts shared group payload once per message. Initial distribution and rotation still cost per recipient. On member removal establish fresh sender-key state and enforce membership epoch; cannot revoke already received plaintext/keys. Server cannot do ordinary plaintext search or global plaintext dedup without changing privacy model.

## Transaction and routing worked examples

Illustrative SQL/pseudocode for the logical transaction (not executable migration code):

```sql
BEGIN;
SELECT last_sequence, membership_version FROM conversation_state
WHERE conversation_id = 'CHAT1' FOR UPDATE;
-- Check idempotency and membership; return prior result on retry.
UPDATE conversation_state SET last_sequence = 6 WHERE conversation_id = 'CHAT1';
-- Insert M106 at sequence 6, CM_A4 -> M106/6, and outbox event.
COMMIT;
-- Only now acknowledge acceptance and attempt immediate delivery.
```

```mermaid
sequenceDiagram
 participant A as Alice
 participant M as Message Service
 participant S as MySQL
 participant D as Delivery Service
 participant B as Bob
 A->>M: SEND CM_A4 (via WS)
 M->>S: Lock CHAT1, persist M106/6 + outbox
 S-->>M: Commit
 M-->>A: ACCEPTED M106/6
 M->>D: Immediate delivery attempt
 D->>D: Ensure pending record, resolve route
 D->>B: NEW_MESSAGE (via WS)
 B->>B: Decrypt, persist, deduplicate
 B-->>D: Delivery ACK (via WS)
```

Example registry record: `Bob_D1 -> {server: WS7, connection: C91, epoch: 12, lease: ...}`. Bob reconnects to WS9 at epoch 13. A delayed disconnect from WS7 must compare epoch 12 and leave epoch 13 intact. A Delivery Service cache hit for WS7 fails, triggers refresh and bounded retry. The mailbox remains pending until Bob ACKs.

### Mailbox schema (illustrative CQL)

```sql
CREATE TABLE pending_messages_by_device (
 device_id TEXT, time_bucket TEXT, delivery_id TEXT,
 conversation_id TEXT, message_id TEXT, sequence_number BIGINT,
 payload_reference TEXT,
 PRIMARY KEY ((device_id, time_bucket), delivery_id)
);
```

Delivery ID must be stable across RPC and Kafka paths. The exact mailbox cursor ordering/index and reconciliation protocol are open; this schema expresses the lookup key, not a complete sync implementation.

### Failure matrix

| Failure | Recovery / invariant |
|---|---|
| Sender times out after commit | Retry same client ID, return existing message and sequence |
| Transaction rolls back | Counter rolls back too |
| RPC lost after commit | Outbox/CDC replay |
| Both delivery paths execute | Same delivery identity; skip ACKed records; client dedup |
| Recipient offline | Pending mailbox until ACK/expiry |
| Old route cached | Refresh registry, bounded retry |
| Group membership changes | Snapshot/version at acceptance, key rotation |
| Fan-out partially completes | Do not reclaim payload; durable recovery required |
| Primary failover | Fence old primary and preserve acknowledged commits |

## Interview walkthrough

1. Draw connection and durable acceptance paths separately.
2. Explain three IDs and transaction serialization per conversation.
3. Walk direct RPC and Kafka recovery, then offline reconnect.
4. Extend to group membership snapshots, device fan-out and ACK aggregation.
5. Explain client-side encryption, key directory and encrypted asset lifecycle.
6. Discuss scaling, hot conversations, failover and unresolved recovery details.

## Open questions

Multi-region failover, reconnect storms, mailbox reconciliation, durable fan-out recovery and key lifecycle remain to be explored.

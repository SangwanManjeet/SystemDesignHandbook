---
status: draft
title: WhatsApp-like Messaging System — Quick Revision
tags:
  - messaging
  - websockets
  - encryption
---

# WhatsApp-like Messaging System — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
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

## Core decisions

Direct and group messaging, linked devices, offline delivery, receipts and encrypted media. WebSockets maintain connections; MySQL transaction accepts messages and assigns conversation sequence; Kafka recovers delivery and fans out groups; Cassandra stores pending device mailboxes; Redis routes devices; SQLite stores client history/outbox. Signal-style E2EE keeps plaintext and private keys on devices.

## Data model

| Table / store | Key | Purpose |
|---|---|---|
| conversation_state | conversation ID | Last sequence, membership version |
| messages | conversation ID + sequence | Ciphertext, server message ID |
| message_idempotency | conversation ID + sender device + client ID | Stable retry mapping |
| conversation_members | conversation ID + user ID | Membership and join/leave sequence |
| message_deliveries | conversation ID + message ID + device ID | ACK state |
| pending_messages_by_device | device ID + time bucket; delivery ID | Offline sync |
| groups_by_user | user ID | Group listing projection |
| Redis registry | device ID (user/device mapping) | Server, connection, epoch, lease |
| assets_by_hash / assets_by_id | ciphertext hash / asset ID | Encrypted asset lookup |

Shard authoritative conversation tables by conversation ID. No global sequencer. UUIDv7 or Snowflake-style IDs identify messages; sequence orders a chat.

## Direct message flow

Alice persists CM_A4 in SQLite, encrypts for Bob's device and sends via WebSocket. Message Service locks CHAT1 state, checks retry/membership, increments 5 to 6, inserts M106 + idempotency + outbox in one transaction. ACK after commit. Retry returns M106/6. Delivery Service ensures pending record, resolves Bob route and sends ciphertext. Bob decrypts, persists, deduplicates and ACKs. Acceptance and delivery ACKs are independent.

## Routing and reliability

WebSocket servers own local socket maps. Delivery Service owns remote route cache (Caffeine, 100k entries / 30s TTL examples). Redis miss lookup; stale route invalidate and bounded retry. Epoch-conditional disconnect prevents old connection deleting new mapping. Heartbeats and leases handle failed servers. 200M devices × 200 B = 40 GB raw; 120 GB with three copies. At 100k sockets/server: 2,000 servers before headroom.

## Group flow

G100 sequence 50 -> 51, M501, membership version 4. Capture recipient snapshot at acceptance. Kafka keyed by group ID, fan-out per device; shared sender-key ciphertext. Bob and David ACK; Charlie offline retains mailbox reference. On reconnect Charlie fetches pending messages and orders by sequence. Membership removal at seq55/version5 excludes David from seq56; rotate sender keys. No topic per group. Batch deliveries by target WS server.

## Delivery guarantees and retention

At-least-once transport, effectively-once creation/display through stable IDs and deduplication. Direct RPC after commit + durable outbox recovery. Pending state exists even for online recipients until ACK. Mailbox cursor spans chats; sequence orders within chat. Buffer gaps, request missing messages, handle skip/control records. Cleanup ciphertext only after required ACKs or expiry and completed fan-out. Keep idempotency records for retry horizon (30 days example); retain sequence counter independently.

## Encryption and media

```mermaid
flowchart LR
 A[Sender compresses and encrypts] --> B[Presigned upload]
 B --> C[Ciphertext blob / CDN]
 A --> D[E2EE message with asset descriptor and key]
 D --> E[Recipient decrypts descriptor]
 C --> F[Download ciphertext]
 E --> G[Verify and decrypt locally]
 F --> G
```

Public identity/prekey bundles in Key Directory; private keys local. Authenticated key agreement (X3DH example), Double Ratchet, safety numbers/key transparency. Group Sender Keys reduce payload encryption work, not initial key distribution. Hash index deduplicates identical ciphertext only; random encryption defeats plaintext equality. Conditional reservation and GC prevent reuse/delete race. Message ACK does not mean media downloaded.

## Interview trade-offs

| Problem | Decision |
|---|---|
| DB commit succeeds, RPC fails | Outbox recovery |
| Duplicate delivery | Deterministic delivery ID + client dedup |
| Sequence gaps | Transactional counter, client gap handling |
| Offline device | Cassandra mailbox, not Kafka |
| Hot group | Serialize acceptance, parallelize delivery |
| Primary failure | Preserve acknowledged commits and fence old primary |

Open: multi-region failover, reconnect storms, mailbox reconciliation, durable fan-out recovery and key lifecycle. Retention and group limits are illustrative, not verified WhatsApp policies.

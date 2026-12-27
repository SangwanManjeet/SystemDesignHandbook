---
status: draft
title: Google Docs-like Collaborative Editor — Quick Revision
tags:
  - collaboration
  - operational-transformation
  - websockets
---

# Google Docs-like Collaborative Editor — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## Architecture

Clients → WebSocket gateways → document-routed session leader → OT → durable operation log → ACK and broadcast. PostgreSQL metadata/ACLs; Cassandra history/comments; S3 snapshots/media; Redis presence/routing; Kafka downstream events.

## OT

Each operation carries ID, base revision and positional edit. Transform against intervening committed operations. ABCDE: A inserts X at 1, B deletes D at 3; transform deletion to 4, result AXBCE. Same-position inserts need deterministic tie-break; overlapping deletes remove only surviving target text. Clients also transform remote edits against pending local edits. ShareDB is an existing OT framework. CRDT (Yjs) uses stable identities and deterministic merges instead.

## Persistence

Internal revisions differ from user-visible versions and snapshots. Five editors × 3 edits/sec × 300 sec = 4500 edits. Store deltas; periodically snapshot and replay subsequent operations. ACK only after durable commit. Undo is a new inverse edit, not global rollback. Client batching reduces messages; group commit reduces I/O.

## Comments and presence

Anchor = block ID + start/end offsets + revision. Insert before shifts both endpoints; insert inside expands; delete inside shrinks; full deletion detaches. Transform in memory, checkpoint periodically, replay history on recovery. Persist comment creation/replies immediately. Redis heartbeat sorted sets track sessions; cursor updates are ephemeral and transformed too.

## Scaling and AI

One fenced leader per document, independent gateways, distributed fan-out for hot documents. Retry with same operation ID. Offline pending edits in IndexedDB. ACL revocation needs authoritative admission checks. Typeahead uses small contextual model; ghost text private until accepted. AI rewrite validates selected range/hash and permissions atomically at acceptance; changed target requires review/regeneration. Accepted AI text is ordinary OT edit. Vector DB optional for cross-document RAG, not rewrite.

## Partitioning

| Component | Key |
|---|---|
| Leader, metadata, ACL, comments, presence | Document ID |
| History | Document ID + revision bucket |
| Gateway | Session ID |
| Kafka edits | Document ID |
| User listing | User ID |
| Media | Asset ID |
| View counters | Document ID + shard |

No exclusive paragraph locks required. Sheets has cell semantics but still needs conflict resolution. Time-series DB optional for analytics. CDN serves static assets and authorized media. All choices are illustrative interview design assumptions.

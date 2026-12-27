---
status: draft
title: Google Docs-like Collaborative Editor — Interview Deep Dive
tags:
  - collaboration
  - operational-transformation
  - crdt
  - websockets
---

# Google Docs-like Collaborative Editor — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

This is an independent interview architecture, not a verified description of Google's production implementation.

## 1. Requirements and scale

Create, edit, share, restore documents; simultaneous rich-text editing, comments, presence, media, offline editing, search, notifications, autocomplete and AI refinement. Prioritize immediate local response, convergence, durable acknowledged edits and access control.

Assume 1 billion documents, 5 million concurrent users, 1 million active editors, 3 edits/sec/editor, 200 bytes/edit and 3 other recipients/edit. This yields 3 million edits/sec, 600 MB/s raw ingress, 9 million remote deliveries/sec and 51.84 TB/day if sustained. Excludes replication, compression and presence.

## 2. Architecture

```mermaid
flowchart TD
 C[Clients with local replicas] <--> G[WebSocket gateways]
 G <--> L[Document session leader and OT]
 L --> O[Durable operation log]
 L --> F[Fan-out gateways]
 O --> K[Kafka downstream events]
 K --> S[Snapshot service]
 S --> B[S3 snapshots]
 K --> I[Search and notifications]
 C --> A[Application service]
 A --> P[PostgreSQL metadata and ACL]
 L --> R[Redis presence and routing]
 C --> AI[AI and typeahead]
 AI --> C
```

Application service handles CRUD, sharing and listing. Session service owns live document, revision, operation mailbox, active anchors and broadcasting. Redis is not the authoritative edit store.

## 3. Document model

Structured blocks with stable IDs, text, formatting spans, tables and asset references. Operations target block and offset. Structural operations split, merge or move blocks. Ropes or piece tables avoid copying large strings. Use consistent Unicode offset units across replicas.

## 4. Operational Transformation

ABCDE at revision 10. Alice inserts X at offset 1; Bob deletes D at offset 3. Alice commits first: AXBCDE. Bob's original offset would delete C. Transform to 4, yielding AXBCE. Database serialization alone cannot preserve intended targets.

| Concurrent edits | Transformation |
|---|---|
| Insert before another insert | Shift latter right |
| Delete before insertion | Shift left |
| Same-position inserts | Deterministic tie-break |
| Overlapping deletes | Adjust position and length |
| Identical deletes | No-op |
| Insert inside deleted range | Defined conflict semantics |

Example overlapping deletes: ABCDEFG; A deletes BCD, B deletes DEF. A leaves AEFG; transformed B deletes EF, leaving AG. ShareDB is an existing OT framework. Interview expectations: explain examples, convergence, causality, intention preservation and limitations; full algorithm and proofs are specialist knowledge.

## 5. Server protocol

```json
{"documentId":"D101","operationId":"OP501","clientId":"C1","baseVersion":10,"type":"INSERT","position":1,"text":"X"}
```

One leader serializes admissions. Validate permissions, operation ID and base revision; transform against committed operations after base revision; commit transformed edit with next revision; update memory; ACK and broadcast.

```javascript
// Conceptual serialized execution, not a complete OT implementation.
async function accept(op) {
  const prior = await lookupCommittedOperation(op.operationId);
  if (prior) return prior;
  await validatePermission(op);
  let transformed = op;
  for (const edit of historyAfter(op.baseVersion)) {
    transformed = transform(transformed, edit);
  }
  const committed = await fencedCommit(transformed, revision + 1, epoch);
  apply(document, committed);
  revision = committed.revision;
  broadcast(committed);
  return committed;
}
```

Commit must enforce epoch, expected revision and deduplication. A Cassandra append plus etcd lease alone does not guarantee fencing. One concrete option is sharded transactional PostgreSQL authoritative log with document head, unique operation ID and outbox in one transaction, projecting history to Cassandra. A replicated consensus log is another option.

## 6. Client synchronization

Apply edits optimistically. Maintain confirmed revision, one outstanding operation and buffered subsequent edits. Transform incoming remote edit against pending local edits and transform pending edits against remote edit. Example Bob inserts Y at 3 in ABCDE; Alice inserts X at 1; Bob displays AXBCYDE, pending Y offset becomes 4. Do not resend outstanding edit as a new operation. ACK removes matching outstanding edit; revision gaps trigger catch-up. Offline pending edits persisted in IndexedDB.

## 7. CRDT comparison

Stable IDs or variable-length position identifiers permit deterministic merges. Fractional positions illustrate insertion without renumbering, but floats exhaust precision and concurrent allocations collide. Reference-based sequences use IDs such as (client,counter), neighboring references and sometimes tombstones. Causal dependencies still matter. Yjs and Automerge are existing libraries. Yjs state vectors help exchange missing insertion state; deletion information is synchronized too. CRDT is attractive for offline editing but metadata and compaction add complexity. Centralized OT is our chosen design.

## 8. Queues and batching

Client batching (20–100 ms illustrative) composes compatible edits or sends ordered batches; local typing remains immediate. At 3 keystrokes/sec a 50 ms window often contains one edit. Per-document FIFO mailbox establishes accepted order subject to dependencies. Group commit persists multiple revisions in one I/O batch. Kafka handles downstream search, notifications, analytics and snapshot triggers. External pre-OT queue is possible but adds latency and does not replace transformation.

## 9. History and snapshots

```sql
CREATE TABLE document_operations (
 document_id text, revision_bucket bigint, revision bigint,
 operation_id text, user_id text, operation_data text,
 created_at timestamp,
 PRIMARY KEY ((document_id, revision_bucket), revision)
) WITH CLUSTERING ORDER BY (revision ASC);
```

Bucket = floor(revision/10000). Cassandra schema supports history reads; authoritative commits require fencing as above. Snapshot metadata keyed by document ID and revision points to S3 object/checksum. At revision 1250 load snapshot 1200 and replay 50 edits. Snapshot a consistent committed revision; publish pointer after object write. Retain history needed by offline clients, anchors and history policy. Snapshot alone cannot transform arbitrary stale OT edits.

Five editors × 3 edits/sec × 300 sec = 4500 operations, 0.9 MB raw at 200 bytes each. Internal revisions, snapshots and user-visible versions are distinct. Group visible versions by sessions, time or named checkpoints. Editor already knows the changes; full diff not required per edit.

## 10. Undo and restore

Undo reverses user's own edit transformed against later edits, not everyone's changes. Retain deleted text or enough history to reconstruct it. Undo/redo are new operations. Restore historical version as new revision. Track changes uses explicit suggestion metadata and acceptance/rejection.

## 11. Comment anchors — detailed examples

Store comment ID, document ID, block ID, author, text, start/end offsets, anchor revision, status and optional original selected text. Half-open ranges. Hello world at V100: [6,11). Insert Dear plus space at 0 → [11,16) at V101.

Original ABCDEFG, comment CDE [2,5):

| Edit | New anchor | Highlight |
|---|---|---|
| Insert X at 1 | [3,6) | CDE |
| Insert X at 3 | [2,6) | CXDE |
| Delete B | [1,4) | CDE |
| Delete D | [2,4) | CE |
| Delete G | [2,5) | CDE |
| Delete CDE | [2,2) | Detached |

```javascript
function transformAnchor(anchor, op) {
  if (anchor.detached) return anchor;
  let {start, end} = anchor;
  const p = op.position;
  if (op.type === 'INSERT') {
    const n = op.text.length;
    if (p <= start) { start += n; end += n; }
    else if (p < end) end += n;
  } else if (op.type === 'DELETE') {
    const n = op.length;
    const map = x => x <= p ? x : x >= p+n ? x-n : p;
    start = map(start); end = map(end);
  }
  return {...anchor, start, end, detached: start === end};
}
```

Example excludes boundary insertions, includes interior insertions and preserves detached status. Rich text needs block split/merge and replacement rules. Cursor and selection mapping uses similar rules with endpoint affinity.

### Anchor persistence and recovery

1000 comments × 20 edits/sec could generate 20,000 writes/sec. Avoid this: load active anchors into session memory, transform with committed edits, periodically checkpoint anchor and revision. Clients derive movement from edit stream. Persist comment creation, replies and resolution immediately. A comment submitted at V100 while server at V101 is transformed before acceptance; reconcile pending local edit dependencies first. Serialize creation with document admission and use durable idempotent comment events. On crash load anchor checkpoint and replay after its own revision, even if document snapshot is newer. Do not prune needed history. Use version-conditional checkpoints. Stable blocks and lazy interval trees reduce work. CRDT relative positions avoid numerical shifts but still need deletion and GC policy.

## 12. Presence and comments storage

Redis ZSET presence:{docId}: session ID → last heartbeat. Session metadata includes user, gateway and role. Remove stale sessions, deduplicate users across tabs, throttle cursor updates and broadcast latest state. Presence ephemeral; comments durable. Cassandra comments by document and optional bucket; comment-ID lookup if required. PostgreSQL also reasonable for threads. Historical view count differs from live presence; use deduplicated view events and sharded counters, optionally HyperLogLog for approximate unique viewers.

## 13. Session servers, routing and failover

Stateful leader owns current document, revision, recent edits, anchors and mailbox. Hash document ID for placement, etcd ownership and epoch, Redis routing cache. Gateways independently distribute connections; edits for one document reach same leader. Idle documents evicted after durable commit. Failover increments epoch, fences stale commits, restores snapshot and log, clients resend same operation IDs. ACK only after durable commit; duplicate retry returns existing revision. Hot documents separate edit sequencing from fan-out; limit editors if needed and coalesce presence.

## 14. Metadata, permissions and media

PostgreSQL documents(doc_id, owner_id, title, status), ACL(doc_id, principal_id, role), user-centric listing projection. Owner/editor/commenter/viewer. Revocation requires authoritative ACL version or serialized barrier; async invalidation alone leaves stale window. Check reads, edits, comments, search, AI and media. Upload binary via authorized presigned URL, validate asset, insert asset ID via OT. CDN serves static editor assets and authorized immutable snapshots/media. Avoid binary payloads in edit log.

## 15. Typeahead

Contextual completion differs from search trie autocomplete. Small language model, optionally dictionary/n-gram fallback. Debounce, limit context, cancel stale requests, validate cursor/context on arrival. Ghost text private until accepted; accepted text is normal OT insert. Isolate private prediction caches by tenant/user.

## 16. AI paragraph refinement

Send instruction, document ID, block/range, base revision and selected-text hash. AI service checks permissions, builds prompt, calls LLM and streams proposal. If another edit shifts selection but text intact, map range and allow acceptance. If target changed, show conflict or regenerate; if deleted or permission revoked, reject. Validate target hash and permissions atomically with acceptance at session leader. Replacement is compound OT transaction with user attribution and AI provenance; undo normally. OT cannot ensure semantic preservation of another person's edits. No vector DB needed for selected-text rewrite. Optional cross-document RAG uses versioned passages, async embeddings and authoritative ACL checks before inference.

## 17. Sheets vs Docs

Blocks reduce edit scope without locks. Exclusive locks cause waiting, lease expiry and cross-block coordination. Sheets uses cell operations; independent cells commute, same-cell edits need conflict policy, row insertion shifts coordinates, formulas need dependency recalculation. Do not assume Google Sheets uses exclusive cell locks.

## 18. Search, caching and async events

Kafka committed events feed Elasticsearch, notifications, analytics, snapshots and optional vector indexing. Durable outbox or replayable committed log, idempotent consumers and version checks. Search enforces current ACL. Cache routing, metadata, permissions with invalidation, active document and recent operations in leader memory. Time-series DB optional for usage metrics, not necessary for revision-range retrieval.

## 19. Partitioning

| Component | Key |
|---|---|
| Session ownership, metadata, ACL | Document ID |
| User document list | User ID |
| Operation history | Document ID + revision bucket |
| Snapshot metadata | Document ID |
| S3 snapshots | Document ID + revision |
| Comments | Document ID + optional bucket |
| Presence | Document ID |
| WebSocket routing | Session ID |
| Kafka edits | Document ID |
| Notifications | Recipient ID |
| Search | Document ID |
| Media | Asset ID |
| View counters | Document ID + shard |
| AI requests | Request ID; user quotas |
| Vector passages | Document/passage ID |

## 20. Interview checklist

Explain four OT scenarios, pending local edits, durable ACK, one fenced leader, snapshots and history, comment anchor transformations, presence, offline recovery, hot document fan-out and AI stale-target validation. Manual typing, paste, accepted autocomplete and accepted AI rewrite all use the same collaborative editing protocol.

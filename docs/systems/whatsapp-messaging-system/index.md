---
status: draft
tags:
  - messaging
  - websockets
  - encryption
---

# WhatsApp-like Messaging System

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** one-to-one and group messaging over WebSockets with linked devices, offline delivery, sent/delivered/read receipts, end-to-end encryption and encrypted media. The server stores and routes ciphertext only. This is a reference architecture, not WhatsApp's actual protocol or internals.

!!! info "Draft"
    Both documents are written and awaiting review. They are more compact than the other deep dives, and list open questions at the end. Numbers are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How are connections tracked and messages routed to the right server? | [Deep Dive § Connection management](deep-dive.md#connection-management-and-routing-cache) |
| How is a message accepted exactly once and given a per-chat sequence? | [Deep Dive § Three core tables](deep-dive.md#three-core-tables-and-sample-records) |
| How do offline devices receive messages on reconnect? | [Deep Dive § Offline delivery](deep-dive.md#offline-delivery-and-client) |
| Why direct RPC plus an outbox instead of Kafka only? | [Deep Dive § Direct delivery latency](deep-dive.md#direct-delivery-latency) |
| How does group fan-out handle membership changes and receipts? | [Deep Dive § Group message flow](deep-dive.md#group-message-flow-and-records) |
| How do end-to-end encryption and encrypted media work? | [Deep Dive § End-to-end encryption](deep-dive.md#end-to-end-encryption) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | ~4 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | ~10 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [Distributed Message Queue](../distributed-message-queue/index.md): delivery and acknowledgement semantics (placeholder).
- [Distributed Blob Store](../distributed-blob-store/index.md): the encrypted media storage layer (placeholder).

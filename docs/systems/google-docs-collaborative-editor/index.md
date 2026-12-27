---
status: draft
tags:
  - collaboration
  - operational-transformation
  - websockets
---

# Google Docs-like Collaborative Editor

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** real-time collaborative rich-text editing with immediate local response, convergence across editors, durable acknowledged edits, version history and restore, comments that stay attached as text moves, live presence, offline editing, sharing and access control, plus AI typeahead and paragraph rewrites. This is an independent interview architecture, not Google's implementation.

!!! info "Draft"
    Both documents are written and awaiting review. The quick revision is very compact (~2 min). Scale numbers are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How does Operational Transformation keep concurrent edits correct? | [Deep Dive §4](deep-dive.md#4-operational-transformation) |
| How does the server order and durably acknowledge edits? | [Deep Dive §5](deep-dive.md#5-server-protocol) |
| How does a client handle its own pending edits plus remote ones? | [Deep Dive §6](deep-dive.md#6-client-synchronization) |
| OT or CRDT, and why? | [Deep Dive §7](deep-dive.md#7-crdt-comparison) |
| How are history, snapshots and restore stored? | [Deep Dive §9, §10](deep-dive.md#9-history-and-snapshots) |
| How do comment highlights follow the text as it is edited? | [Deep Dive §11](deep-dive.md#11-comment-anchors-detailed-examples) |
| What happens when the document's session leader crashes? | [Deep Dive §13](deep-dive.md#13-session-servers-routing-and-failover) |
| How can an AI rewrite be applied safely while others keep editing? | [Deep Dive §16](deep-dive.md#16-ai-paragraph-refinement) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | ~2 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | ~10 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [WhatsApp-like Messaging System](../whatsapp-messaging-system/index.md): WebSocket gateways, per-conversation sequencing and idempotent retries.
- [Typeahead Suggestion System](../typeahead-suggestion-system/index.md): search-style prefix autocomplete, in contrast to contextual typeahead (§15).
- [Distributed Sharded Counter](../distributed-sharded-counter/index.md): the view-counter pattern in §12.

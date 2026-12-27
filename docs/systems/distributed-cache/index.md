---
status: planned
tags:
  - caching
  - key-value
---

# Distributed Cache

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--planned">Planned</span>

**Scope:** An in-memory key-value cache spread across many nodes, placed in front of a slower primary store.

!!! warning "Design not written yet"
    This system has not been designed in the handbook yet. The questions below define what the design must answer; they are not answers.

## Questions the design must answer

- How are keys mapped to nodes, and what moves when a node joins or leaves?
- Which eviction policy is used, and how is it implemented in O(1)?
- How are cache stampedes and hot keys handled?
- What replication and consistency guarantees does the cache offer?

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--planned">Planned</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--planned">Planned</span> |

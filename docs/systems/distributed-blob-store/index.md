---
status: planned
tags:
  - storage
  - object-storage
---

# Distributed Blob Store

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--planned">Planned</span>

**Scope:** An object store for large immutable binary objects with very high durability.

!!! warning "Design not written yet"
    This system has not been designed in the handbook yet. The questions below define what the design must answer; they are not answers.

## Questions the design must answer

- How is object metadata separated from object data, and who owns each?
- How are large objects chunked, placed and uploaded (multipart)?
- Replication vs erasure coding: what are the durability and cost trade-offs?
- How are corruption and lost disks detected and repaired?

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--planned">Planned</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--planned">Planned</span> |

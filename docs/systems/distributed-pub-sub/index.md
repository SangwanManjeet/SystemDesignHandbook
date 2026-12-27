---
status: planned
tags:
  - messaging
  - streaming
---

# Distributed Pub/Sub

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--planned">Planned</span>

**Scope:** A publish-subscribe system that fans events out from topics to many independent subscribers.

!!! warning "Design not written yet"
    This system has not been designed in the handbook yet. The questions below define what the design must answer; they are not answers.

## Questions the design must answer

- How is a topic partitioned and how do consumer groups track their position?
- How does fan-out scale with the number of subscribers?
- How long are events retained, and how do subscribers replay?
- Which delivery semantics are offered, and what does exactly-once require?

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--planned">Planned</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--planned">Planned</span> |

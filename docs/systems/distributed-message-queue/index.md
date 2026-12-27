---
status: planned
tags:
  - messaging
  - queues
---

# Distributed Message Queue

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--planned">Planned</span>

**Scope:** A durable queue that decouples producers from consumers with at-least-once delivery.

!!! warning "Design not written yet"
    This system has not been designed in the handbook yet. The questions below define what the design must answer; they are not answers.

## Questions the design must answer

- How are messages persisted, replicated and acknowledged?
- How are messages leased to consumers and redelivered after failures?
- What ordering guarantees exist, and at what scope?
- How are poison messages and dead-letter queues handled?

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--planned">Planned</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--planned">Planned</span> |

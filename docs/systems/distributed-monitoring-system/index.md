---
status: planned
tags:
  - observability
  - time-series
---

# Distributed Monitoring System

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--planned">Planned</span>

**Scope:** A metrics platform that collects, stores, queries and alerts on time-series data from many services.

!!! warning "Design not written yet"
    This system has not been designed in the handbook yet. The questions below define what the design must answer; they are not answers.

## Questions the design must answer

- Push vs pull collection: which is used, and why?
- How are time series stored and compressed, and how is high cardinality controlled?
- How are queries over long time ranges served (downsampling, rollups)?
- How is the alerting pipeline kept reliable when the monitored system is failing?

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--planned">Planned</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--planned">Planned</span> |

---
status: planned
tags:
  - rate-limiting
  - api-gateway
---

# Distributed Rate Limiter

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--planned">Planned</span>

**Scope:** A service that enforces request quotas per client or API key across many gateway instances.

!!! warning "Design not written yet"
    This system has not been designed in the handbook yet. The questions below define what the design must answer; they are not answers.

## Questions the design must answer

- Which algorithm (token bucket, sliding window, ...) fits which quota type?
- Where is counter state stored, and how is it updated atomically?
- What happens to limiting when the counter store is unavailable (fail open vs fail closed)?
- How much over-admission is tolerated across regions?

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--planned">Planned</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--planned">Planned</span> |

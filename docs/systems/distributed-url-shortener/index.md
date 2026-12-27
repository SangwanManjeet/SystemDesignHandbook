---
status: draft
tags:
  - url-shortener
  - sharding
  - caching
---

# Distributed URL Shortener

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** a TinyURL-style service: create compact links (generated or custom alias), redirect to the original URL with low latency, support expiry, revocation and click analytics. Read-heavy (1B redirects/day vs 10M creations/day), multi-region, and codes are never reused.

!!! info "Draft"
    Both documents are written and awaiting review. Capacity numbers and TTL policies are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How much traffic and storage, and is 7 characters enough? | [Deep Dive §2](deep-dive.md#2-capacity-estimation) |
| How are unique short codes generated without a per-request global lock? | [Deep Dive §5](deep-dive.md#5-range-based-unique-id-generation) |
| Why two collections, and how is each sharded? | [Deep Dive §6](deep-dive.md#6-data-model-and-sharding) |
| How are concurrent duplicate creations and alias collisions resolved? | [Deep Dive §7](deep-dive.md#7-creation-concurrency-and-custom-aliases) |
| Why not just hash the URL to seven characters? | [Deep Dive §8](deep-dive.md#8-alternative-deterministic-hash-generation) |
| How is the redirect path cached, and when is a miss really a 404? | [Deep Dive §10](deep-dive.md#10-redirect-path-and-cache-design) |
| How does it work across regions and region failures? | [Deep Dive §11](deep-dive.md#11-multi-region-data-placement-and-routing) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--draft">Draft</span> |

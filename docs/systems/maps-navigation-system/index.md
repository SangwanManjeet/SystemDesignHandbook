---
status: draft
tags:
  - maps
  - routing
  - geospatial
---

# Google Maps-like Navigation System

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** map rendering, place and address search, location-aware autocomplete, driving directions and alternatives, live traffic, ETA, and turn-by-turn navigation with rerouting. Walking, transit and full offline routing are extensions. This is an independently proposed architecture, not Google's implementation.

!!! info "Draft"
    Both documents are written and awaiting review. Capacity, latency and cache lifetimes are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How much GPS telemetry arrives, and how big is the road graph? | [Deep Dive §2](deep-dive.md#2-capacity-estimation) |
| How are map tiles generated, versioned and cached? | [Deep Dive §5](deep-dive.md#5-vector-tiles) |
| How does location-aware autocomplete handle typos and distant places? | [Deep Dive §7](deep-dive.md#7-location-search-and-autocomplete) |
| How is the road network stored for fast routing without a graph database? | [Deep Dive §8](deep-dive.md#8-routing-graph-representation) |
| How do hierarchical overlays make long routes fast? | [Deep Dive §9](deep-dive.md#9-hierarchical-shortest-path) |
| How do noisy GPS points become per-road traffic speeds? | [Deep Dive §10, §11](deep-dive.md#10-traffic-collection-and-map-matching) |
| Why can a traffic change alter the shortcut path, not just its cost? | [Deep Dive §13](deep-dive.md#13-dynamic-weights-and-shortcut-customization) |
| How is ETA predicted for traffic at arrival time? | [Deep Dive §14](deep-dive.md#14-eta-and-future-traffic) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | ~5 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | ~17 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [Typeahead Suggestion System](../typeahead-suggestion-system/index.md): phrase autocomplete; Maps autocomplete differs by returning verified, location-ranked place IDs.
- [Distributed Search System](../distributed-search-system/index.md): the inverted index, BM25 and Top-K merge behind place search.

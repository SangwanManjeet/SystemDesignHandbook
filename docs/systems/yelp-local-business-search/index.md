---
status: draft
tags:
  - geospatial
  - search
  - reviews
---

# Yelp-like Local Business Search

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** search nearby businesses by name, category, distance and rating; autocomplete; business details with paginated reviews and photos; and durable review and photo submission with correct rating summaries. Search and ratings are eventually consistent. This is an independent interview architecture, not Yelp's implementation.

!!! info "Draft"
    Both documents are written and awaiting review. Sizes, thresholds and latency budgets are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| Why Elasticsearch for search, and when is PostGIS actually needed? | [Deep Dive §4](deep-dive.md#4-postgresql-versus-elasticsearch-versus-postgis) |
| How does an adaptive quadtree decide which indexes to search? | [Deep Dive §7](deep-dive.md#7-adaptive-quadtree-concrete-example) |
| How does Elasticsearch merge results across shards? | [Deep Dive §8](deep-dive.md#8-elasticsearch-distributed-query) |
| How is a hot geographic cell split without downtime? | [Deep Dive §9](deep-dive.md#9-directory-persistence-and-resharding) |
| How are ratings kept correct under edits, deletes and retries? | [Deep Dive §11](deep-dive.md#11-ratings-and-ranking) |
| How are search results cached when every user's location differs? | [Deep Dive §13](deep-dive.md#13-caching-and-correctness) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | ~5 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | ~16 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [Google Maps-like Navigation System](../maps-navigation-system/index.md): the location search and autocomplete this design reuses.
- [Distributed Search System](../distributed-search-system/index.md): the inverted index, BKD trees and query-then-fetch behind Elasticsearch.
- [Distributed Sharded Counter](../distributed-sharded-counter/index.md): salted partial aggregation for very hot businesses.

---
status: draft
tags:
  - autocomplete
  - trie
---

# Typeahead Suggestion System

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** return the top 10 safe prefix completions within 200 ms as the user types, with regional popularity, personalization, fresh trends and typo fallback. Popularity is eventually consistent; urgent privacy removals apply immediately. This is a proposed design, not a description of any search engine's internals.

!!! info "Draft"
    Both documents are written and awaiting review. They are more compact than most deep dives. Latency and capacity numbers are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How are whole phrases stored and searched by prefix in a trie? | [Deep Dive §4](deep-dive.md#4-phrases-in-memory) |
| What does the trie serving cluster look like, and what happens on a cache miss? | [Deep Dive §5](deep-dive.md#5-trie-serving-cluster) |
| Why shard by lexicographic range instead of hash? | [Deep Dive §6](deep-dive.md#6-sharding-and-metadata) |
| How are search logs turned into counts without double counting? | [Deep Dive §7](deep-dive.md#7-aggregation-and-cassandra) |
| How is a new index version built and rolled out safely? | [Deep Dive §8](deep-dive.md#8-persistence-and-deployment) |
| How do trending queries show up within a minute? | [Deep Dive §9](deep-dive.md#9-freshness-and-ranking) |
| Where does generative AI fit, and where does it not? | [Deep Dive §10](deep-dive.md#10-generative-ai) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | ~3 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | ~10 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [Distributed Search System](../distributed-search-system/index.md): full-text search that typeahead feeds into; it also uses FSTs for prefix lookups.
- [Distributed Cache](../distributed-cache/index.md): the prefix-result caching layer (placeholder).

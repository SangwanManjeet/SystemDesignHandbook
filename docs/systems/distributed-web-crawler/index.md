---
status: draft
tags:
  - crawler
  - scheduling
  - politeness
---

# Distributed Web Crawler

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** discover URLs from seeds, sitemaps and links; fetch public pages politely at 50K fetches/s; extract content; deduplicate URLs and documents; filter spam; recrawl adaptively; and feed a search index. Search serves an eventually consistent snapshot, not the live web. This is a proposed interview architecture, not a search engine's actual crawler.

!!! info "Draft"
    Both documents are written and awaiting review. Capacities, TTLs and policies are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How fast must the crawler run, and what actually limits throughput? | [Deep Dive §2](deep-dive.md#2-capacity) |
| How are new URLs deduplicated before scheduling? | [Deep Dive §4](deep-dive.md#4-url-discovery-and-registry) |
| How is "what is due soon" stored durably in Cassandra? | [Deep Dive §5](deep-dive.md#5-durable-crawl-schedule-partition-vs-clustering-keys) |
| How does the URL frontier balance priority and per-host politeness? | [Deep Dive §6–§8](deep-dive.md#6-frontier-ownership-and-redis-structures) |
| How do concurrent dispatchers avoid hitting the same host at once? | [Deep Dive §9, §10](deep-dive.md#9-dispatcher-algorithm-and-atomicity) |
| How do you handle a host with 10 million URLs? | [Deep Dive §11](deep-dive.md#hot-hosts-and-backpressure) |
| How are near-duplicate pages and crawler traps detected? | [Deep Dive §14, §15](deep-dive.md#15-content-deduplication-and-quality) |
| Why is S3 optional on the search path? | [Deep Dive §17](deep-dive.md#17-retention-and-why-s3-is-optional) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | ~5 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | ~16 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [Distributed Search System](../distributed-search-system/index.md): the index this crawler feeds; its deep dive (§10) sketches crawling as an extension.
- [Distributed Task Scheduler](../distributed-task-scheduler/index.md): the same due-time Redis sorted sets, leases and fencing tokens.
- [Typeahead Suggestion System](../typeahead-suggestion-system/index.md): another batch pipeline that turns raw data into a served index.

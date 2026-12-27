---
status: draft
tags:
  - distributed-systems
  - redis
  - counters
---

# Distributed Sharded Counter

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** like/unlike counters for tweets that stay fast for viral content (100K changes/sec on one tweet). The user–tweet relationship is durable; the displayed total is eventually consistent. Shard counts grow and shrink dynamically. Financial or strictly linearizable counters are out of scope.

!!! info "Draft"
    Both documents are written and awaiting review. Capacity numbers and thresholds are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| Why does one atomic counter fail for a viral tweet? | [Deep Dive §2](deep-dive.md#2-capacity-and-intuition) |
| How is the like relationship kept durable and deduplicated? | [Deep Dive §4](deep-dive.md#4-apis-and-durable-data-model) |
| Which key partitions each layer, and why? | [Deep Dive §5](deep-dive.md#5-all-partitioning-layers) |
| How are retried events applied to Redis only once? | [Deep Dive §6](deep-dive.md#6-counter-writes-and-event-idempotency) |
| How is aggregation work found without scanning every counter? | [Deep Dive §7](deep-dive.md#7-dirty-counter-registry) |
| How are shards added and safely removed? | [Deep Dive §9](deep-dive.md#9-configuration-and-dynamic-shard-sizing) |
| How is a lost Redis state rebuilt without double counting? | [Deep Dive §11](deep-dive.md#11-recovery-and-reconciliation) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--draft">Draft</span> |

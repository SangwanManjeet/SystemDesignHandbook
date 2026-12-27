---
status: draft
tags:
  - social-network
  - timeline
---

# Twitter-like System

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** post and delete tweets, likes, reposts, follows, search, profile timelines, a chronological Following feed and a ranked For You feed, at 250M DAU / 500M posts per day. Durable posts and read-your-own-write; counts and fan-out are eventually consistent. Messaging and ads are out of scope. This is a reference architecture, not Twitter's actual infrastructure.

!!! info "Draft"
    Both documents are written and awaiting review. Capacity numbers, model weights and latency budgets are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How much load, and why is naive fan-out 1.16M writes/sec? | [Deep Dive §1](deep-dive.md#1-requirements-and-capacity) |
| How are tweets, the social graph and home timelines modelled? | [Deep Dive §4](deep-dive.md#4-data-models) |
| How does an author always see their own new tweet? | [Deep Dive §5](deep-dive.md#5-posting-and-read-your-own-write) |
| Push, pull or hybrid fan-out, and how are celebrities handled? | [Deep Dive §6](deep-dive.md#6-timeline-strategies) |
| How do fan-out workers deliver to millions of followers safely? | [Deep Dive §7](deep-dive.md#7-fan-out-worker-internals) |
| How does merged-feed pagination avoid skipping tweets? | [Deep Dive §9](deep-dive.md#9-hydration-and-pagination) |
| How is the For You feed ranked at request time? | [Deep Dive §13](deep-dive.md#13-for-you-recommendations-runtime-vs-offline) |
| How does deleting a tweet remove it from millions of feeds? | [Deep Dive §14](deep-dive.md#14-deletion-privacy-and-authorization) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [Distributed Sharded Counter](../distributed-sharded-counter/index.md): the like/repost counter design in §11.
- [Distributed Search System](../distributed-search-system/index.md): inverted index and Top-K merge behind tweet search.
- [YouTube-like Video Platform](../youtube-video-platform/index.md): the same feed ranking and "enforce authorization on read" patterns.

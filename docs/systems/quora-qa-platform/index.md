---
status: draft
tags:
  - qa-platform
  - feeds
  - semantic-search
---

# Quora-like Q&A Platform

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** questions and answers with media, votes and comments; semantic question search and precise duplicate-question suggestions; a personalized feed built from followed people, topics and questions plus recommendations; useful-answer ranking; and causally ordered comments.

!!! info "Draft"
    Both documents are written and awaiting review. They are more compact than the other deep dives, and list open questions at the end. Numbers are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How do semantic search and duplicate detection work, and why are they different? | [Deep Dive § Search versus duplicate detection](deep-dive.md#search-versus-duplicate-detection) |
| How is answer ranking kept cheap when votes change? | [Deep Dive § Search and ranking](deep-dive.md#search-and-ranking) |
| How is the feed built from authors, topics and followed questions? | [Deep Dive § Feed service](deep-dive.md#feed-service) |
| How are inferred interests and recommendations computed? | [Deep Dive § Recommendation service](deep-dive.md#recommendation-service) |
| How are comments shown in causal order across replicas? | [Deep Dive § Distributed comment ordering](deep-dive.md#distributed-comment-ordering) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | ~4 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | ~7 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [Twitter-like System](../twitter-like-system/index.md): the hybrid push/pull feed model this design extends with topics and questions.
- [Distributed Search System](../distributed-search-system/index.md): keyword search, which this design replaces with ANN retrieval.

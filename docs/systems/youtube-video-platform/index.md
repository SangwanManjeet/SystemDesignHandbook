---
status: draft
tags:
  - video
  - cdn
  - recommendations
  - authorization
---

# YouTube-like Video Platform

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** a global video-on-demand platform: upload, transcode and stream at adaptive quality; search, personalized feeds, comments, reactions and "Ask AI" with timestamp citations; public, unlisted and private videos with enforceable revocation. Live streaming, ads and copyright matching are out of scope. This is a reference architecture, not a description of YouTube's proprietary internals.

!!! info "Draft"
    Both documents are written and awaiting review. Capacity numbers and timings are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How big is ingest, delivery and transcoding at this scale? | [Deep Dive §2](deep-dive.md#2-capacity-estimation) |
| How do uploads reach S3 without passing through API servers? | [Deep Dive §4](deep-dive.md#4-api-and-upload-flow) |
| How is a long video transcoded in parallel safely? | [Deep Dive §5](deep-dive.md#5-distributed-transcoding-and-media-packaging) |
| How is metadata sharded with Vitess, and how are channel videos listed? | [Deep Dive §7](deep-dive.md#7-metadata-vitess-and-partitioning) |
| How are recommendations generated without scoring every video for every user? | [Deep Dive §8](deep-dive.md#8-recommendations-and-feed-generation) |
| How are comments stored, paginated and hydrated with author profiles? | [Deep Dive §10](deep-dive.md#10-comments-and-cross-service-joins) |
| How does Ask AI map answers to video timestamps? | [Deep Dive §12](deep-dive.md#12-passage-store-and-ask-ai) |
| How does making a video private actually stop it being served? | [Deep Dive §13, §14](deep-dive.md#13-authorization-source-of-truth-and-policy-propagation) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | 25–30 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [Distributed Search System](../distributed-search-system/index.md): inverted index, shard-local Top-K and pagination used by video search.
- [Distributed Sharded Counter](../distributed-sharded-counter/index.md): the like/view counter design reused in §11.
- [Distributed Task Scheduler](../distributed-task-scheduler/index.md): leases and fencing used for transcode tasks.

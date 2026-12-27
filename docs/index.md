---
hide:
  - navigation
---

# System Design Interview Handbook

First-principles notes for **senior system design interviews**. Each design explains *why* a component exists before *how* it works, follows the data through the system, and uses concrete keys, partitions, nodes and requests rather than abstract boxes.

<div class="grid cards" markdown>

-   :material-book-education-outline:{ .lg .middle } **Fundamentals**

    ---

    Reusable distributed-systems concepts: partitioning, replication, consistency, consensus, failure detection.

    [:octicons-arrow-right-24: Fundamentals](fundamentals/index.md)

-   :material-cube-outline:{ .lg .middle } **Building Blocks**

    ---

    Internals of the storage engines, caches, queues and indexes that real systems are built from.

    [:octicons-arrow-right-24: Building Blocks](building-blocks/index.md)

-   :material-sitemap-outline:{ .lg .middle } **System Designs**

    ---

    End-to-end designs, each with a 5–10 minute **Quick Revision** and a 20–30 minute **Interview Deep Dive**.

    [:octicons-arrow-right-24: System Designs](systems/index.md)

-   :material-file-document-edit-outline:{ .lg .middle } **Guide & Templates**

    ---

    How the handbook is organised, writing conventions and the two page templates.

    [:octicons-arrow-right-24: Guide](guide/index.md)

</div>

## Systems

| # | System | Quick Revision | Interview Deep Dive | Status |
|---|--------|----------------|---------------------|--------|
| 1 | [Distributed Cache](systems/distributed-cache/index.md) | [Read](systems/distributed-cache/quick-revision.md) | [Read](systems/distributed-cache/deep-dive.md) | <span class="chip chip--planned">Planned</span> |
| 2 | [Distributed Rate Limiter](systems/distributed-rate-limiter/index.md) | [Read](systems/distributed-rate-limiter/quick-revision.md) | [Read](systems/distributed-rate-limiter/deep-dive.md) | <span class="chip chip--planned">Planned</span> |
| 3 | [Distributed Message Queue](systems/distributed-message-queue/index.md) | [Read](systems/distributed-message-queue/quick-revision.md) | [Read](systems/distributed-message-queue/deep-dive.md) | <span class="chip chip--planned">Planned</span> |
| 4 | [Distributed Pub/Sub](systems/distributed-pub-sub/index.md) | [Read](systems/distributed-pub-sub/quick-revision.md) | [Read](systems/distributed-pub-sub/deep-dive.md) | <span class="chip chip--planned">Planned</span> |
| 5 | [Distributed Blob Store](systems/distributed-blob-store/index.md) | [Read](systems/distributed-blob-store/quick-revision.md) | [Read](systems/distributed-blob-store/deep-dive.md) | <span class="chip chip--planned">Planned</span> |
| 6 | [Distributed Search System](systems/distributed-search-system/index.md) | [Read](systems/distributed-search-system/quick-revision.md) | [Read](systems/distributed-search-system/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 7 | [Distributed Monitoring System](systems/distributed-monitoring-system/index.md) | [Read](systems/distributed-monitoring-system/quick-revision.md) | [Read](systems/distributed-monitoring-system/deep-dive.md) | <span class="chip chip--planned">Planned</span> |
| 8 | [Distributed Task Scheduler](systems/distributed-task-scheduler/index.md) | [Read](systems/distributed-task-scheduler/quick-revision.md) | [Read](systems/distributed-task-scheduler/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 9 | [Distributed Sharded Counter](systems/distributed-sharded-counter/index.md) | [Read](systems/distributed-sharded-counter/quick-revision.md) | [Read](systems/distributed-sharded-counter/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 10 | [Distributed URL Shortener](systems/distributed-url-shortener/index.md) | [Read](systems/distributed-url-shortener/quick-revision.md) | [Read](systems/distributed-url-shortener/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 11 | [YouTube-like Video Platform](systems/youtube-video-platform/index.md) | [Read](systems/youtube-video-platform/quick-revision.md) | [Read](systems/youtube-video-platform/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 12 | [Twitter-like System](systems/twitter-like-system/index.md) | [Read](systems/twitter-like-system/quick-revision.md) | [Read](systems/twitter-like-system/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 13 | [Quora-like Q&A Platform](systems/quora-qa-platform/index.md) | [Read](systems/quora-qa-platform/quick-revision.md) | [Read](systems/quora-qa-platform/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 14 | [WhatsApp-like Messaging System](systems/whatsapp-messaging-system/index.md) | [Read](systems/whatsapp-messaging-system/quick-revision.md) | [Read](systems/whatsapp-messaging-system/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 15 | [Typeahead Suggestion System](systems/typeahead-suggestion-system/index.md) | [Read](systems/typeahead-suggestion-system/quick-revision.md) | [Read](systems/typeahead-suggestion-system/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 16 | [Google Maps-like Navigation System](systems/maps-navigation-system/index.md) | [Read](systems/maps-navigation-system/quick-revision.md) | [Read](systems/maps-navigation-system/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 17 | [Yelp-like Local Business Search](systems/yelp-local-business-search/index.md) | [Read](systems/yelp-local-business-search/quick-revision.md) | [Read](systems/yelp-local-business-search/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 18 | [Uber-like Ride-Hailing System](systems/uber-ride-hailing-system/index.md) | [Read](systems/uber-ride-hailing-system/quick-revision.md) | [Read](systems/uber-ride-hailing-system/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 19 | [Distributed Web Crawler](systems/distributed-web-crawler/index.md) | [Read](systems/distributed-web-crawler/quick-revision.md) | [Read](systems/distributed-web-crawler/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 20 | [Google Docs-like Collaborative Editor](systems/google-docs-collaborative-editor/index.md) | [Read](systems/google-docs-collaborative-editor/quick-revision.md) | [Read](systems/google-docs-collaborative-editor/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 21 | [CI/CD Code Deployment System](systems/code-deployment-system/index.md) | [Read](systems/code-deployment-system/quick-revision.md) | [Read](systems/code-deployment-system/deep-dive.md) | <span class="chip chip--draft">Draft</span> |
| 22 | [LeetCode-like Online Judge](systems/leetcode-online-judge/index.md) | [Read](systems/leetcode-online-judge/quick-revision.md) | [Read](systems/leetcode-online-judge/deep-dive.md) | <span class="chip chip--draft">Draft</span> |

!!! info "Status legend"
    <span class="chip chip--planned">Planned</span> placeholder page, no design content yet ·
    <span class="chip chip--draft">Draft</span> being written, may be incomplete ·
    <span class="chip chip--done">Complete</span> reviewed and ready for revision

## How to read a design

```mermaid
flowchart LR
    A[System overview] --> B[Quick Revision<br/>5–10 min]
    A --> C[Interview Deep Dive<br/>20–30 min]
    B <-->|switch anytime| C
    C -.->|links to| D[Fundamentals &<br/>Building Blocks]
```

1. **Before an interview** — read the *Quick Revision* page and its cheat sheet.
2. **While learning** — read the *Interview Deep Dive*, following links to fundamentals and building blocks.
3. Use the buttons at the top of every system page to switch between the two flavours, and the footer links for previous / next page.

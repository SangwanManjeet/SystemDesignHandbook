---
status: draft
tags:
  - online-judge
  - sandboxing
  - leaderboard
---

# LeetCode-like Online Judge

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** browse and search problems, run and submit code in many languages, get a verdict from a secure sandboxed judge, compete in timed contests with live rankings and ratings, and track progress, history and streaks. Also covers discussions and plagiarism checks. This is an independent interview design, not LeetCode's implementation.

!!! info "Draft"
    Both documents are written and awaiting review. Scoring rules and capacity numbers are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How is a submission stored and queued without being lost? | [Deep Dive §4, §5](deep-dive.md#4-submission-admission-and-storage) |
| What does a judge worker do, and where is the trust boundary? | [Deep Dive §6, §7](deep-dive.md#6-online-judge-worker-internals) |
| How is untrusted code isolated and its runtime measured fairly? | [Deep Dive §8](deep-dive.md#8-secure-execution-and-measurements) |
| How are contest penalties computed when results arrive out of order? | [Deep Dive §11, §12](deep-dive.md#12-contest-scoring-tables-and-out-of-order-results) |
| How does the live leaderboard rank 500K contestants? | [Deep Dive §13, §14](deep-dive.md#13-redis-leaderboard) |
| How is "problems solved" counted correctly under retries and rejudges? | [Deep Dive §16](deep-dive.md#16-unique-solved-counts-and-rejudging) |
| How is plagiarism detected without comparing every pair? | [Deep Dive §18](deep-dive.md#18-plagiarism-and-contest-integrity) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | ~4 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | ~14 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [CI/CD Code Deployment System](../code-deployment-system/index.md): the same outbox, leased workers and isolated execution of untrusted code.
- [Distributed Task Scheduler](../distributed-task-scheduler/index.md): leases, attempt IDs and fencing tokens for at-least-once execution.
- [Distributed Sharded Counter](../distributed-sharded-counter/index.md): derived counters with idempotent, versioned updates.

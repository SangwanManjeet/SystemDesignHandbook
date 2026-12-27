---
status: draft
tags:
  - ci-cd
  - workflow-dag
  - deployment
---

# CI/CD Code Deployment System

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** a multi-tenant CI/CD platform: Git-triggered pipelines defined as DAGs, isolated build and test workers, immutable artifacts, staging and production deployments with approvals, secrets, progressive regional rollouts (rolling, blue-green, canary), automatic rollback, live logs and audit history. This is a proposed architecture, not a specific vendor's internals.

!!! info "Draft"
    Both documents are written and awaiting review. Capacity figures, lease durations and rollout thresholds are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How many workers does the platform need? | [Deep Dive §1](deep-dive.md#1-requirements-and-capacity) |
| How does a job become READY only when all its parents succeed? | [Deep Dive §7](deep-dive.md#7-deep-dive-how-ready-jobs-reach-workers) |
| Why an outbox, and polling vs CDC? | [Deep Dive §7](deep-dive.md#why-outbox) |
| How is one tenant prevented from taking every worker? | [Deep Dive §7](deep-dive.md#fairness-example) |
| Why is a deployment not just a long-running job? | [Deep Dive §11](deep-dive.md#11-why-deployment-is-a-special-job) |
| How do two releases avoid deploying to production at the same time? | [Deep Dive §13](deep-dive.md#13-deployment-locks-leases-and-fencing) |
| What happens when the rollout controller crashes halfway? | [Deep Dive §15](deep-dive.md#15-reconciliation-loop-and-controller-crash) |
| How do canary health checks and database migrations keep rollback safe? | [Deep Dive §16, §17](deep-dive.md#17-monitoring-and-database-migrations) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | ~4 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | ~15 min | <span class="chip chip--draft">Draft</span> |

## Related designs

- [Distributed Task Scheduler](../distributed-task-scheduler/index.md): the same outbox, leases and fencing tokens for at-least-once job execution.
- [Distributed Web Crawler](../distributed-web-crawler/index.md): another fairness-aware scheduler with Redis as a rebuildable index.
- [Distributed Message Queue](../distributed-message-queue/index.md): delivery semantics behind the execution queues (placeholder).

---
status: draft
tags:
  - scheduling
  - distributed-systems
  - queues
---

# Distributed Task Scheduler

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

<span class="chip chip--draft">Draft</span>

**Scope:** a service that accepts one-time and recurring (cron) tasks and executes them at the scheduled time on CPU/GPU worker pools, with priorities, retries and execution history. Not a DAG workflow engine or hard real-time scheduler.

!!! info "Draft"
    Both documents are written and awaiting review. Capacity numbers and intervals are illustrative assumptions.

## Questions the design answers

| Question | Answer in |
|----------|-----------|
| How are task definitions, runs and attempts modelled? | [Deep Dive §4](deep-dive.md#4-apis-and-data-models) |
| How is due work discovered without missing near-term tasks? | [Deep Dive §6](deep-dive.md#6-postgresql-to-redis-schedule-loaders) |
| How are logical partitions, database shards and Redis slots related? | [Deep Dive §7](deep-dive.md#7-shards-redis-slots-and-partition-ownership) |
| How is dispatch made reliable across PostgreSQL and RabbitMQ? | [Deep Dive §8](deep-dive.md#8-reliable-dispatch-why-lua-is-not-enough) |
| How do leases and fencing tokens handle worker failure? | [Deep Dive §9, §10](deep-dive.md#9-queue-routing-and-execution-ownership) |
| How does the write-heavy database scale? | [Deep Dive §11](deep-dive.md#11-scaling-rds-writes) |

## Documents

| Document | Reading time | Status |
|----------|--------------|--------|
| [Quick Revision](quick-revision.md) | 5–10 min | <span class="chip chip--draft">Draft</span> |
| [Interview Deep Dive](deep-dive.md) | 20–30 min | <span class="chip chip--draft">Draft</span> |

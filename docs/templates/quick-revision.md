---
title: Quick Revision Template
---

<!--
  HOW TO USE: copy to docs/systems/<system-name>/quick-revision.md,
  replace the title, remove this comment and replace every "TODO" prompt.
  Target reading time: 5–10 minutes.
-->

# <System Name> — Quick Revision

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

!!! abstract "Template"
    This is the Quick Revision template. Each section shows what to write; replace the prompts with the actual design.

## 1. Problem and scope

TODO: One paragraph — what the system does, who uses it, what is explicitly out of scope.

## 2. Requirements

| Functional | Non-functional |
|------------|----------------|
| TODO | TODO: latency target (e.g. p99), availability, durability, scale |

## 3. High-level architecture

```mermaid
flowchart LR
    %% TODO: replace with the real architecture. Name actual technologies.
    Client[Client] -->|request| LB[Load Balancer]
    LB --> Svc[Service]
    Svc -->|read / write| DB[(Primary Store)]
    Svc -->|lookup| Cache[(Cache)]
    Svc -->|publish| MQ[[Event Log]]
```

## 4. Technology stack

| Component | Technology | Why |
|-----------|-----------|-----|
| TODO | TODO | TODO: the access pattern it fits |

## 5. Core components

| Component | Responsibility | State (persistent / runtime) |
|-----------|----------------|------------------------------|
| TODO | TODO | TODO |

## 6. APIs and data models

```http
TODO  POST /v1/...
```

| Entity | Primary key | Partition key | Notes |
|--------|-------------|---------------|-------|
| TODO | TODO | TODO | TODO |

## 7. Write and read flows

**Write:** TODO — numbered steps, including when the write is acknowledged.

**Read:** TODO — numbered steps, including cache hit / miss behaviour.

## 8. Key algorithms and data structures

| Algorithm / structure | Used for | Complexity |
|-----------------------|----------|------------|
| TODO | TODO | TODO |

## 9. Partitioning, replication and caching

- **Partitioning:** TODO — key, scheme, routing.
- **Replication:** TODO — factor, leader / leaderless, ack policy.
- **Caching:** TODO — key format, TTL, invalidation.

## 10. Consistency and failure handling

TODO: Consistency guarantee, and what happens when a node, a replica or the network fails.

## 11. Key trade-offs

| Decision | Chosen | Alternative | Why |
|----------|--------|-------------|-----|
| TODO | TODO | TODO | TODO |

## 12. Interview talking points

- TODO: the 4–6 points you must say out loud.

## 13. Cheat sheet

!!! tip "Remember"
    TODO: 5–8 one-line facts — numbers, keys, guarantees, the one diagram to draw first.

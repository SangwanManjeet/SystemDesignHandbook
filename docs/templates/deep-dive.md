---
title: Interview Deep Dive Template
---

<!--
  HOW TO USE: copy to docs/systems/<system-name>/deep-dive.md,
  replace the title, remove this comment and replace every "TODO" prompt.
  Target reading time: 20–30 minutes. Delete sections that do not apply.
-->

# <System Name> — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

!!! abstract "Template"
    This is the Interview Deep Dive template. Not every section applies to every system — delete irrelevant ones rather than forcing content.

## 1. Problem statement and scope

TODO: What we are building, for whom, and what is out of scope.

## 2. Functional requirements

- TODO

## 3. Non-functional requirements

| Property | Target | Notes |
|----------|--------|-------|
| Latency | TODO | p50 / p99 |
| Availability | TODO | |
| Durability | TODO | |
| Consistency | TODO | |

## 4. Assumptions and capacity estimation

!!! note "Illustrative assumptions"
    Label every number as an assumption and show the arithmetic.

| Quantity | Assumption | Derivation | Result |
|----------|-----------|------------|--------|
| TODO | TODO | TODO | TODO |

## 5. API design

```http
TODO  POST /v1/...
Content-Type: application/json
```

```json
{ "TODO": "sample request" }
```

```json
{ "TODO": "sample response" }
```

## 6. High-level architecture

```mermaid
flowchart LR
    %% TODO: replace with the real architecture. Show control plane vs data plane.
    subgraph DataPlane[Data plane]
        Client[Client] --> LB[Load Balancer] --> Svc[Service]
        Svc --> DB[(Primary Store)]
    end
    subgraph ControlPlane[Control plane]
        Meta[(Cluster Metadata)]
    end
    Svc -.->|routing table| Meta
```

## 7. Technology choices

| Component | Choice | Why it fits | Alternative | Switch when |
|-----------|--------|-------------|-------------|-------------|
| TODO | TODO | TODO | TODO | TODO |

## 8. Data models

TODO: For each store — what is stored and why, owning service, keys, indexes, key queries, consistency, lifecycle.

```sql
-- TODO: schema
```

| Field | Sample value |
|-------|--------------|
| TODO | TODO |

## 9. Component responsibilities

TODO: For each component — responsibility, persistent state, runtime state, who it talks to.

## 10. Write path

```mermaid
sequenceDiagram
    %% TODO: replace with the real write path
    participant C as Client
    participant S as Service
    participant D as Store
    C->>S: write request
    S->>D: persist
    D-->>S: ack
    S-->>C: 200 OK
```

TODO: Explain when and why the write is acknowledged.

## 11. Read path

TODO: Sequence diagram and explanation, including cache hit and miss.

## 12. Component internals

TODO: The one or two components the interviewer will drill into.

## 13. Algorithms and data structures

```javascript
// TODO: algorithm example
```

TODO: Why this structure fits; time and space complexity.

## 14. Partitioning and routing

TODO: Partition key, scheme, how a request finds its partition, how nodes are discovered, how hot partitions are avoided. Distinguish logical partitions from physical nodes.

## 15. Replication and consistency

TODO: Replication factor, topology, ack policy, consistency guarantee, read-your-writes behaviour.

## 16. Caching and invalidation

TODO: Key format, value format, TTL, invalidation strategy, stampede protection.

## 17. Concurrency, race conditions and idempotency

TODO: Concurrent-write coordination, idempotency keys, deduplication.

## 18. Failure scenarios and recovery

| Failure | Detection | Impact | Recovery |
|---------|-----------|--------|----------|
| TODO | TODO | TODO | TODO |

## 19. Scaling and bottlenecks

TODO: How the design evolves from a single node to a distributed system; adding and removing nodes; rebalancing.

## 20. Performance optimisations

- TODO

## 21. Monitoring, metrics and alerts

| Metric | Why | Alert threshold |
|--------|-----|-----------------|
| TODO | TODO | TODO |

## 22. Trade-offs and alternatives

| Decision | Chosen | Alternative | Trade-off |
|----------|--------|-------------|-----------|
| TODO | TODO | TODO | TODO |

## 23. Follow-up questions

??? question "TODO: likely interviewer question"
    TODO: concise answer.

## 24. 45-minute presentation plan

| Minutes | Focus | Draw / say |
|---------|-------|-----------|
| 0–5 | Requirements and scope | TODO |
| 5–10 | Estimates and APIs | TODO |
| 10–20 | High-level architecture | TODO |
| 20–35 | Deep dive on 1–2 components | TODO |
| 35–45 | Failures, scaling, trade-offs | TODO |

## 25. Summary

TODO: Final architecture recap and a list of **unresolved design decisions**.

## References

- TODO: links to official documentation or papers.

# Writing Conventions

Rules that keep every design consistent, accurate and interview-oriented.

## Content principles

- Explain **why** a component is needed before **how** it works.
- Trace how data moves: which service writes it, where it is stored, who maintains it, how it is read back.
- Use concrete examples — real keys, partition numbers, node names and sample records.
- Keep **one coherent reference architecture** per system. Mention alternatives briefly, with when you would switch.
- Do not duplicate fundamentals; link to the relevant [Fundamentals](../fundamentals/index.md) or [Building Blocks](../building-blocks/index.md) page.
- When designing the internals of Redis, Kafka, S3 etc., do not use that same product as a black box for the central problem.
- Label illustrative assumptions and distinguish the *proposed* architecture from *verified* internals of real products.

## Always distinguish

| Pair | Why it matters |
|------|----------------|
| Logical partition vs physical node vs replica vs worker process | Partitions move between nodes; replicas copy partitions; workers execute |
| Persistent state vs temporary runtime state | Determines what survives a restart and what must be rebuilt |
| Global metadata vs local node metadata vs application data vs cached data | Determines ownership, consistency and recovery |
| Control plane vs data plane | Control plane decides placement; data plane serves requests |

## Required details

=== "Databases"

    What is stored and why, owning service, primary / partition / clustering keys, secondary indexes, key queries, consistency requirements, lifecycle and cleanup. Provide SQL or CQL schemas and sample records.

=== "Caches"

    Key format, value format, TTL and invalidation strategy.

=== "Messaging"

    Topic or queue name, partition key, event format, acknowledgement behaviour and delivery guarantee.

=== "Algorithms"

    Why the algorithm or data structure fits this system, plus time and space complexity where meaningful. Use JavaScript for algorithm examples.

## Formatting

- File and directory names: `kebab-case`.
- Diagrams: Mermaid only. Every system needs a high-level architecture diagram; add sequence, ER, state or flowchart diagrams where they materially help.
- Code fences always carry a language: `javascript`, `sql`, `cql`, `json`, `bash`, `yaml`.
- Use admonitions sparingly — `!!! tip` for key insights, `!!! warning` for pitfalls.
- Use relative links (`../fundamentals/index.md`) so the strict build can validate them.

## Pre-publish checklist

- [ ] Diagrams and text describe the same architecture
- [ ] Partition keys match the access patterns
- [ ] Schemas support the example queries
- [ ] Capacity calculations re-checked
- [ ] Replication and acknowledgement guarantees stated
- [ ] Race conditions, retries and failure scenarios covered
- [ ] Cross-partition pagination cannot skip or duplicate results
- [ ] Technology choices consistent across both documents
- [ ] Assumptions labelled; unresolved decisions listed
- [ ] `mkdocs build --strict` passes

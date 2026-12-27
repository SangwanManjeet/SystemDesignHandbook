# Building Blocks

Internals of the storage engines, data structures and infrastructure products that system designs are built from. Pages here describe **how real components work**, with links to official documentation; proposed designs live under [System Designs](../systems/index.md).

!!! info "No pages written yet"
    The topics below are the planned backlog. Each becomes a page at `docs/building-blocks/<topic>.md` when written, and gets added to the `Building Blocks` section of `mkdocs.yml`.

## Storage engines and data structures

| Topic | Planned file | Status |
|-------|--------------|--------|
| Write-ahead log | `write-ahead-log.md` | <span class="chip chip--planned">Planned</span> |
| B+ trees | `b-plus-trees.md` | <span class="chip chip--planned">Planned</span> |
| LSM trees and SSTables | `lsm-trees.md` | <span class="chip chip--planned">Planned</span> |
| Bloom filters | `bloom-filters.md` | <span class="chip chip--planned">Planned</span> |
| Inverted indexes | `inverted-indexes.md` | <span class="chip chip--planned">Planned</span> |
| Erasure coding and checksums | `erasure-coding.md` | <span class="chip chip--planned">Planned</span> |
| Time-series compression | `time-series-compression.md` | <span class="chip chip--planned">Planned</span> |

## Infrastructure internals

| Topic | Planned file | Status |
|-------|--------------|--------|
| Redis internals | `redis.md` | <span class="chip chip--planned">Planned</span> |
| Kafka internals | `kafka.md` | <span class="chip chip--planned">Planned</span> |
| Cassandra internals | `cassandra.md` | <span class="chip chip--planned">Planned</span> |
| PostgreSQL internals | `postgresql.md` | <span class="chip chip--planned">Planned</span> |
| Elasticsearch / OpenSearch internals | `elasticsearch.md` | <span class="chip chip--planned">Planned</span> |
| Prometheus TSDB internals | `prometheus.md` | <span class="chip chip--planned">Planned</span> |

!!! warning "Avoid circular designs"
    When a system design builds the internals of one of these products (for example, the [Distributed Cache](../systems/distributed-cache/index.md) versus Redis), the product must not be used as a black box to solve the central problem.

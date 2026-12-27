# Fundamentals

Reusable distributed-systems concepts that system designs link to instead of re-explaining. Pages here are **product-independent**.

!!! info "No pages written yet"
    The topics below are the planned backlog. Each becomes a page at `docs/fundamentals/<topic>.md` when written, and gets added to the `Fundamentals` section of `mkdocs.yml`.

| Topic | Planned file | Status | Needed by |
|-------|--------------|--------|-----------|
| Back-of-the-envelope estimation | `capacity-estimation.md` | <span class="chip chip--planned">Planned</span> | All systems |
| Partitioning (range, hash, directory) | `partitioning.md` | <span class="chip chip--planned">Planned</span> | All systems |
| Consistent hashing and virtual nodes | `consistent-hashing.md` | <span class="chip chip--planned">Planned</span> | Cache, Blob Store, Rate Limiter |
| Replication (leader-follower, leaderless, quorums) | `replication.md` | <span class="chip chip--planned">Planned</span> | All systems |
| Consistency models | `consistency-models.md` | <span class="chip chip--planned">Planned</span> | All systems |
| Consensus and leader election (Raft) | `consensus-raft.md` | <span class="chip chip--planned">Planned</span> | Message Queue, Blob Store metadata |
| Failure detection (heartbeats, gossip, phi accrual) | `failure-detection.md` | <span class="chip chip--planned">Planned</span> | All systems |
| Delivery semantics and idempotency | `delivery-semantics.md` | <span class="chip chip--planned">Planned</span> | Message Queue, Pub/Sub |
| Logical clocks and ordering | `logical-clocks.md` | <span class="chip chip--planned">Planned</span> | Cache, Message Queue |
| Caching patterns and invalidation | `caching-patterns.md` | <span class="chip chip--planned">Planned</span> | Cache, Search |
| Rate-limiting algorithms | `rate-limiting-algorithms.md` | <span class="chip chip--planned">Planned</span> | Rate Limiter |
| Backpressure and flow control | `backpressure.md` | <span class="chip chip--planned">Planned</span> | Message Queue, Pub/Sub, Monitoring |

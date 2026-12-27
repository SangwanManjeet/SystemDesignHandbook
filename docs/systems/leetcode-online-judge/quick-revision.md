---
status: draft
title: "LeetCode-like Online Judge — Quick Revision"
tags:
  - online-judge
  - sandboxing
  - leaderboard
---

# LeetCode-like Online Judge — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## Requirements and scale

Browse, search and filter problems; run sample/custom tests; submit solutions in multiple languages; contests, rankings, history, progress, discussions and integrity checks. Assume 20M submissions/day (~231/s average), 3,000/s peak, 3s average slot occupancy: 9,000 peak execution slots. At 5 KB/code, 100 GB/day raw source storage.

## Architecture

Client → API → Submission Service → durable code + PostgreSQL submission/outbox → CDC/Kafka → Judge Scheduler → execution queue → sandbox worker → trusted validator → durable verdict/outbox → SSE and independent consumers.

PostgreSQL: authoritative metadata, submissions, progress and scoring. S3: source and versioned test bundles. Cassandra: history projections. Redis: rankings, solved bitmap, catalog cache and optional scheduling. Kafka: durable events. Elasticsearch: optional search.

## Online Judge

- Pin problem, test suite, checker, harness and runtime versions. Queue references, not large payloads.
- Trusted worker fetches source and caches immutable test bundles on local SSD. Supply only current input to untrusted sandbox; keep expected outputs outside.
- Generate language-specific harness from function signature. Compile once in isolation; run cases in fresh processes or controlled batches. Fail fast for all-or-nothing judging.
- Use hardened sandbox/microVM, no network, restricted filesystem, CPU/memory/process/output limits and watchdog. Measure resource usage externally. Queue delay is not TLE. Define per-case versus suite budget and overall deadline.
- Warm clean runtime images; never reuse dirty user state. Validate output with exact, unordered, tolerance or custom checker.
- Lease, attempt ID and fencing protect retries; infrastructure failure is not wrong answer. Commit verdict and outbox before notifying user.

## Contest leaderboard

- Server admission timestamp determines eligibility and penalty, not judge completion time.
- Persist per-submission facts, per-user/problem result and participant aggregate. Co-locate scoring by (contestId,userId).
- Example: P1 worth 3 points, first AC at 10 min after one failed attempt; penalty 15 min with 5-min failure rule. Repeated AC gives no extra points.
- Recompute problem result from submissions ordered by admission time, apply delta to participant aggregate in transaction. Handles late results and rejudging.
- Redis ZSET per contest: score = points*M - penaltySeconds, M > maximum possible penalty; stay within exact integer precision. ZADD absolute score, ZREVRANK for ordinal rank, ZREVRANGE for top K. Explicit tie policy.
- Atomic Lua checks result version in co-located hash before updating ZSET. Redis is derived; rebuild from DB.
- 500k users refreshing every 5s = 100k reads/s. Cache pages, coalesce requests. Shard only if measured bottleneck; hash user into shards, merge local top K with max heap; global shared rank = 1 + sum of strictly higher scores across shards.
- At deadline close admission, drain eligible submissions, verify scoring and integrity completion, persist official rankings and calculate ratings idempotently.

## User progress

- Independent consumers update history, progress, activity, contest and statistics. Repartition by user or contest participant if needed.
- Unique (user,problem) record: attempted/solved, accepted count, first AC. Increment unique solved only on 0→positive accepted count. Repeated AC increments submission count, not solved count.
- Deduplicate delivery separately from repeated valid submissions. Keep latest evaluation per submission; rejudge applies verdict delta, not another attempt. Update progress, counters and outbox atomically on user shard.
- Cassandra history by (user,month), ordered by submitted_at; problem history by (user,problem,year). Source not duplicated.
- Daily activity by user/date; topic counts overlap. Redis solved bitmap: 10k dense problem IDs = 1.25 KB raw/user. Filter catalog AND topic AND NOT solved in application.
- Return verdict immediately; profile and rankings eventually converge. Client may overlay pending progress without double counting.

## Other features

Catalog: PostgreSQL indexes/full-text search or Elasticsearch; combine catalog filters with user progress. Contest registration and access rules enforced server-side. Discussions: problem/time bucket, replies by thread, unique vote records and derived counters. Plagiarism: separate consumer group, token/AST fingerprints + LSH candidate retrieval, human review; similarity is not proof. Do not block normal verdicts. Contest results provisional until integrity checks finish.

## Partitioning

| Component | Key |
|---|---|
| Submission and attempts | Submission ID |
| Judge queue | Language/resource class/priority |
| Test bundles | Problem ID + version |
| Contest scoring | Contest ID + user ID |
| Registration | Contest ID + user hash bucket |
| Leaderboard | Contest ID (optional user shard) |
| User progress/statistics | User ID |
| History | User ID + month |
| Problem history | User ID + problem ID + year |
| Activity/rating | User ID + date/contest |
| Plagiarism | Contest + problem + fingerprint bucket |

Interview focus: secure judge, correct scoring, idempotent progress. All numbers and rules are illustrative, not verified LeetCode internals.

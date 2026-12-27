---
status: draft
title: "LeetCode-like Online Judge — Interview Deep Dive"
tags:
  - online-judge
  - sandboxing
  - leaderboard
  - redis
---

# LeetCode-like Online Judge — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

This is an independent interview design, not a description of LeetCode's proprietary implementation. Scoring rules and capacity assumptions are illustrative.

## 1. Requirements and capacity

Users browse/filter/search problems, run sample/custom inputs, submit code in multiple languages, view verdicts and history, register for contests, view live rankings and ratings, discuss problems and track progress. Administrators publish versioned problems, tests and editorials. Prioritize secure execution, durable submissions, fair judging, low queue latency and contest availability.

Assume 50M registered users, 5M DAU, 10k problems, 20M submissions/day, peak 3k/s, 3s average execution-slot occupancy and 5KB source. Average 231 submissions/s; peak concurrency 9k slots by Little's Law; raw code 100GB/day or 36.5TB/year. Include custom runs, startup, compilation, retries and headroom in real sizing. 500k contestants × 10 submissions / 5400s = 926/s average during a 90-minute contest. Pre-scale before scheduled contests.

## 2. Architecture

```mermaid
flowchart TD
 C[Client] --> A[API gateway]
 A --> P[Problem and contest services]
 A --> S[Submission service]
 S --> B[S3 source code]
 S --> D[Postgres submission and outbox]
 D --> K[CDC and Kafka]
 K --> J[Judge scheduler]
 J --> Q[Execution queues]
 Q --> W[Trusted judge worker]
 T[Versioned test bundles] --> W
 W --> X[Isolated sandbox]
 X --> W
 W --> R[Trusted validator and result processor]
 R --> E[Durable result and outbox]
 E --> F[Kafka result events]
 F --> L[Contest scoring and Redis ranking]
 F --> U[User progress and history]
 F --> N[SSE notification]
 K --> I[Integrity analysis]
```

Control plane handles admission, scheduling and state; execution plane runs untrusted code. Redis is derived state, not authoritative verdict storage.

## 3. Data model and catalog

PostgreSQL tables: users, problems, problem_versions, problem_topics, test_case_sets, language_configs, submissions, submission_attempts, contests, contest_problems, contest_participants, contest_problem_results, contest_results, user_problem_progress, user_statistics, user_daily_activity, rating_history, discussions, comments and votes.

Problems contain title, slug, description, difficulty, publication status and current version. Many-to-many topic mapping indexed in both query directions. Problem versions pin signature, checker, harness, test bundle, limits and runtime policy. Public samples separate from private hidden tests. Use PostgreSQL indexes and full-text search for 10k problems; Elasticsearch optional for richer relevance. Combine catalog candidate IDs with user solved bitmap before pagination. Enforce contest publication and premium access before serving cached content.

## 4. Submission admission and storage

POST /submissions accepts problem ID, language, code, optional contest ID and idempotency key. Authenticate, rate-limit, validate contest registration/deadline and pin judging versions. Upload immutable source object then commit submission and outbox atomically; clean orphan uploads after safe grace period. Alternative: inline source in transactional DB, avoiding dual-store admission. Never enqueue before source is durable. Return submission ID and PENDING; GET status and SSE support reconnect.

```sql
CREATE TABLE submissions (
 submission_id UUID PRIMARY KEY, user_id BIGINT NOT NULL,
 problem_id BIGINT NOT NULL, problem_version INT NOT NULL,
 contest_id BIGINT, language TEXT, runtime_digest TEXT,
 test_version INT, judge_config_version INT, code_object_key TEXT,
 status TEXT, verdict TEXT, evaluation_version INT,
 runtime_ms BIGINT, memory_kb BIGINT,
 submitted_at TIMESTAMPTZ, completed_at TIMESTAMPTZ
);
```

Separate logical submission from attempts (attempt ID, lease expiry, worker, fencing token, failure reason). Shard by submission ID. Deduplicate API requests with user-scoped idempotency key; a deliberate new submission is distinct.

## 5. Reliable scheduling

Transactional outbox and CDC publish SUBMISSION_CREATED. Scheduler routes by language, resource class and workload (contest, practice, custom runs). Kafka for events, SQS/RabbitMQ for execution or Kafka with explicit lease handling. Weighted fair capacity, per-user quotas, bounded queues, backpressure, autoscaling based on queue age and slot occupancy. Redis optional for pending priority queues and counters; rebuild from durable records. Separate consumer groups for judge and plagiarism. At-least-once delivery requires conditional claims and idempotent results.

## 6. Online Judge: worker internals

Queue message contains submission ID, source key, problem/test versions, runtime digest, priority and contest ID. Trusted worker claims job with lease and fencing token, downloads code, validates checksums and fetches immutable test bundle. Bundle contains manifest, inputs and expected outputs; local SSD LRU keyed by problem/version. Coalesce cache misses and prewarm authorized nodes before contests. Expected outputs never enter user sandbox.

```text
Trusted worker -> clean sandbox (compiler + user code + harness)
Trusted worker -> current test input via bounded IPC
Sandbox -> bounded output + externally measured resource usage
Trusted validator -> verdict
```

## 7. Harness generation and validation

Language-independent signature specifies function name, parameters and return types. Generate wrappers for JavaScript, Python, Java, C++ etc. Include serializers for arrays, linked lists, trees and graphs. Example JS wrapper (inside untrusted sandbox):

```javascript
const fs = require('fs');
// User function twoSum is included by harness generator.
const input = JSON.parse(fs.readFileSync(0, 'utf8'));
process.stdout.write(JSON.stringify(twoSum(input.nums, input.target)));
```

Harness is not a trust boundary. Trusted checker parses bounded output outside sandbox. Two Sum can accept either ordering of indices:

```javascript
function validate(input, output) {
  if (!Array.isArray(output) || output.length !== 2) return false;
  const [i,j] = output;
  return Number.isInteger(i) && Number.isInteger(j) && i >= 0 && j >= 0 &&
    i < input.nums.length && j < input.nums.length && i !== j &&
    input.nums[i] + input.nums[j] === input.target;
}
```

Other validators: exact match, unordered sets, floating tolerance, custom checker, interactive judge and partial-scoring groups. Bound checker resource usage too.

## 8. Secure execution and measurements

Use microVM or hardened sandbox (e.g. Firecracker/gVisor), defense in depth: non-root, restricted syscalls, no external network or credentials, read-only base filesystem, bounded scratch space, CPU/memory/process/output limits. Isolate compilation too. Trusted supervisor enforces CPU budget and wall-clock watchdog; measure entire process tree using appropriate OS controls. Memory cap and peak measurement must include relevant runtime overhead under documented policy. Kill all child processes on timeout. Never trust self-reported resource usage. Distinguish OOM from unrelated runtime errors and infrastructure failures. Use comparable hardware and pinned runtimes for fairness.

Compile once per submission; execute cases in fresh processes or controlled batches with defined state isolation. One logical judge job normally suffices; distribute expensive suites only when needed. Fail fast for all-or-nothing; evaluate required groups for partial scoring. Define per-case versus total CPU limits, wall-clock and compilation limits separately. Example: 150 cases × 20ms = 3s; fails a 2s suite limit but not a 2s per-case limit. Always bound overall job occupancy. Queue delay and sandbox startup are not user execution time.

Prebuilt immutable runtime images and clean prewarmed sandboxes reduce latency. Destroy or restore verified clean state between users. Avoid exposing hidden inputs in user-facing logs except explicitly permitted diagnostic cases; cap output and rate-limit repeated probing.

## 9. Verdict and failure recovery

PENDING → QUEUED → COMPILING → RUNNING → EVALUATED. Verdicts: AC, WA, TLE, MLE, compilation/runtime/output-limit error. Infrastructure error retries separately. Worker renews lease; recovery retries expired attempts; stale completion rejected by fencing token and evaluation generation. Commit verdict and SUBMISSION_EVALUATED outbox in one transaction. Notify user immediately, independent of plagiarism and profile consumers. Rejudge creates a new evaluation version; old attempt cannot overwrite it.

## 10. Contest admission and lifecycle

Contest metadata includes start/end, scoring policy and pinned problem versions. Registration unique by (contest,user), bucket by user hash for large contests. Scheduled → registration → running → ended → finalizing → finalized. Scheduled events are hints; admission validates authoritative timestamps. Submission accepted at 10:59:58 before 11:00 deadline counts even if evaluated at 11:00:05. Define durable admission cutoff and use trusted server timestamp, never client clock. Finalization barrier must include in-flight admissions, pending evaluations, scoring projections and integrity reviews; empty queue alone is insufficient.

## 11. Scoring and penalties

Illustrative rules: problems worth 3,4,5,6 points; award once per solved problem. Rank by points descending, penalty ascending. Penalty per solved problem = elapsed seconds to earliest AC + 300 seconds per eligible failed attempt before AC. No penalty for unsolved problems in this policy.

| Time after start | Problem | Verdict |
|---|---|---|
| 5m | P1 | WA |
| 10m | P1 | AC |
| 15m | P1 | AC |
| 20m | P2 | WA |
| 25m | P2 | WA |
| 30m | P2 | AC |

P1 = 3 points, 15m penalty; P2 = 4 points, 40m penalty. Total 7 points, 55m. Repeated AC does not add points.

## 12. Contest scoring tables and out-of-order results

```sql
CREATE TABLE contest_problem_results (
 contest_id BIGINT, user_id BIGINT, problem_id BIGINT,
 solved BOOLEAN, first_accepted_at TIMESTAMPTZ,
 failed_attempts INT, points_awarded INT, penalty_seconds BIGINT,
 PRIMARY KEY(contest_id,user_id,problem_id)
);
CREATE TABLE contest_results (
 contest_id BIGINT, user_id BIGINT, total_score INT,
 total_penalty_seconds BIGINT, problems_solved INT,
 result_version BIGINT, PRIMARY KEY(contest_id,user_id)
);
```

Co-locate participant facts, per-problem result, aggregate and outbox on shard (contest,user). Maintain latest verdict per submission with evaluation version. Serialize participant updates using row lock/transaction. If S1 submitted at 10:05 finishes at 10:15, and S2 submitted at 10:10 finishes at 10:12, S1 is earliest AC despite arriving later. Late WA may also change penalty. Recompute from relevant facts and apply delta to aggregate, not blindly increment.

```javascript
function scoreProblem(facts, startMs, points) {
  let failures = 0;
  for (const s of [...facts].sort((a,b) =>
    a.submittedAt-b.submittedAt || a.sequence-b.sequence)) {
    if (s.verdict === 'ACCEPTED') return {
      points, solved: true,
      penalty: Math.floor((s.submittedAt-startMs)/1000)+300*failures
    };
    if (s.penaltyEligible) failures++;
  }
  return {points:0, solved:false, penalty:0};
}
```

Facts must be eligible, deduplicated and latest-version only. Transaction updates old-to-new score, penalty and solved deltas, increments result version, emits absolute aggregate via outbox. This also handles invalidation and rejudge.

## 13. Redis leaderboard

Use one ZSET per contest initially. Composite score = points*M - penaltySeconds, where M exceeds maximum possible penalty (bound attempts by policy); exact integers must fit within 2^53. Alice 18 points/2700s => 17997300 for M=1M; Bob 18/3120 => 17996880. Higher score ranks first.

```redis
ZADD leaderboard:{C501} 17997300 Alice
ZADD leaderboard:{C501} 17996880 Bob
ZREVRANGE leaderboard:{C501} 0 99 WITHSCORES
ZREVRANK leaderboard:{C501} Alice
```

Update/rank O(log N), top K O(log N+K). ZREVRANK is zero-based ordinal; shared rank = 1 + count strictly higher scores. Define deterministic exact ties. Store display points/penalty separately if needed.

Atomic version guard using same Redis Cluster hash tag for ZSET and version hash:

```lua
local old = redis.call('HGET', KEYS[2], ARGV[1])
if old and tonumber(old) >= tonumber(ARGV[3]) then return 0 end
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
redis.call('HSET', KEYS[2], ARGV[1], ARGV[3])
return 1
```

ARGV = user, absolute composite score, result version (bounded exact integer). Do not independently expire version hash while retaining scores. Redis rebuild from durable results with snapshot plus event catch-up; avoid older snapshot overwriting newer versions.

## 14. Large contest scaling

500k users refreshing every 5s => 100k reads/s. Cache popular pages 1–2s, coalesce misses, optionally push throttled deltas. A single ZSET lives on one Redis primary even in Cluster. Benchmark before sharding. If needed hash users across shards, use distinct hash tags per shard for score/version keys. Global top K: retrieve local top K and merge with max heap using consistent tie order. Global shared rank: sum ZCOUNT strictly greater than target across shards +1. Arbitrary deep pagination is expensive; use versioned ranking snapshots. Live cross-shard rank may be inconsistent during updates. Persist official rankings after finalization; ratings computed idempotently by contest/result version, with ordered rating history and correction policy.

## 15. User progress: read models

One authoritative result event feeds independent consumer groups: history, progress, activity, contest scoring, problem statistics and notification. Kafka partition by submission ID for lifecycle; downstream repartition by user ID or contest/user for respective ordering. Even ordered topics cannot guarantee submission-time ordering of judge results. Use versions and deduplication.

```sql
CREATE TABLE submissions_by_user (
 user_id bigint, month_bucket text, submitted_at timestamp,
 submission_id uuid, problem_id bigint, language text,
 verdict text, runtime_ms int, memory_kb int, evaluation_version int,
 PRIMARY KEY ((user_id,month_bucket),submitted_at,submission_id)
) WITH CLUSTERING ORDER BY (submitted_at DESC,submission_id ASC);
```

Cassandra history queries current month then previous buckets with cursor containing bucket and clustering key. Problem-specific history partition (user,problem,year) with same clustering. Duplicate metadata intentionally, not source code. Guard projections against stale evaluation versions using conditional updates or serialized version-aware writers; ordinary last-write-wins by arrival time is insufficient.

## 16. Unique solved counts and rejudging

```sql
CREATE TABLE user_problem_progress (
 user_id BIGINT, problem_id BIGINT, total_attempts INT,
 accepted_attempts INT, first_accepted_at TIMESTAMPTZ,
 last_submitted_at TIMESTAMPTZ, solved BOOLEAN,
 PRIMARY KEY(user_id,problem_id)
);
```

User statistics: total submissions, accepted submissions, unique solved and difficulty counters. Co-locate by user ID with per-submission latest applied evaluation, topic counts and outbox. Two distinct problems: duplicate delivery of S1 vs S1 and S2 both accepted for same problem. Dedup alone does not prevent duplicate solved count.

```javascript
// Conceptual transactional pseudocode, current-verdict policy.
async function applyEvaluation(e) {
  await db.transaction(async tx => {
    await tx.lockUser(e.userId);
    const old = await tx.latestApplied(e.submissionId);
    if (old && old.version >= e.evaluationVersion) return;
    const p = await tx.getOrCreateProgress(e.userId,e.problemId);
    const attemptsDelta = old ? 0 : 1;
    const acDelta = Number(e.verdict === 'ACCEPTED') -
      Number(old?.verdict === 'ACCEPTED');
    const nextAC = p.acceptedAttempts + acDelta;
    const solvedDelta = Number(nextAC > 0)-Number(p.acceptedAttempts > 0);
    await tx.updateProgressAndStats(e, attemptsDelta, acDelta, solvedDelta);
    await tx.saveLatestApplied(e);
    await tx.insertProgressOutbox(e.userId);
  });
}
```

Methods represent atomic DB operations, including recomputing first acceptance and best runtime if invalidated. For WA, AC, AC: attempts 3, accepted 2, unique solved 1. Rejudge one AC to WA: accepted 1, solved unchanged. Rejudge last AC to WA: accepted 0, solved decrements under current-verdict policy. Historical solved status is an alternative product policy. Use stable difficulty/topic attribution or rebuild when taxonomy changes.

## 17. Activity, topics, bitmaps and profile consistency

Daily activity by (user,date), trusted submission timestamp and defined timezone. Submission counts increment once; accepted counts adjust on rejudge. If tracking unique daily solves, define whether first-ever solve or distinct solved that day; maintain appropriate dedup facts. Streaks from consecutive active days. Topic counters overlap: Two Sum increments array and hash-table counters on first solve, but total unique +1 only. Profile read models updated asynchronously; return verdict immediately and optionally overlay pending solved IDs on client until projection catches up.

Dense 10k problem IDs => 1250 bytes raw bitmap/user. Redis SETBIT/GETBIT/BITCOUNT. Filter easy AND array AND NOT solved using application-side bitwise operations to avoid cross-slot Redis operations. Cache only active users as needed; durable progress remains source of truth. Version bitmap updates or invalidate and reload to avoid stale events.

## 18. Plagiarism and contest integrity

Separate Kafka consumer group receives submission-created events; normal verdict never waits. Normalize code, remove starter templates, tokenize, AST/fingerprint, MinHash/LSH candidate retrieval then detailed comparison. 500k submissions would require ~125B pair comparisons; index by contest/problem/fingerprint bucket instead. Similarity is not proof, standard algorithms naturally resemble each other; review suspicious cases and support appeals. Provisional rankings until integrity decisions. Do not claim AI-generated code detection is reliable proof.

## 19. Discussions, caching and retention

Discussion by ID; list by problem/time bucket; replies by thread; user-post projection; durable unique vote record plus derived counters. Prevent premature public contest solutions per policy. Cache catalog, public editorials, user progress, contest metadata, leaderboard pages, immutable test bundles and runtime images. Keep private code and hidden tests access-controlled. Retain source and pinned test/runtime versions according to history and rejudge policy; reference-aware cleanup, not age alone. Monitor queue age, slot utilization, verdict latency, infrastructure errors, scoring lag and projection lag.

## 20. Partitioning summary

| Component | Partition key |
|---|---|
| Users | User ID |
| Problems/search | Problem ID |
| Submissions/attempts | Submission ID |
| Source storage | Submission ID |
| Test bundle/cache | Problem ID + version |
| Execution queues | Language/resource/priority |
| Contest metadata | Contest ID |
| Registration | Contest ID + user hash bucket |
| Scoring facts/results/outbox | Contest ID + user ID |
| Leaderboard | Contest ID, optional user shard |
| Progress/stats/topic | User ID |
| History | User ID + month |
| Problem history | User ID + problem ID + year |
| Activity/rating | User ID, date/contest clustering |
| Integrity index | Contest + problem + fingerprint bucket |
| Discussion lists | Problem ID + time bucket |
| Replies | Discussion ID |

## 21. End-to-end and failure checklist

Alice submits S1001 before deadline → durable source and submission → outbox → scheduler → trusted judge loads pinned inputs/runtime → sandbox executes → external checker returns AC → durable verdict/outbox → SSE returns result → contest processor recomputes score → versioned Redis update → progress transaction detects first solve → history/activity projections → integrity review → final rankings and ratings.

Duplicate webhook/API: idempotency. Queue publication failure: outbox. Worker crash: lease/retry/fencing. Sandbox abuse: isolation and bounded resources. Late results: timestamp-based recomputation. Duplicate events: latest evaluation ledger. Redis loss: rebuild. Contest deadline: admission barrier and drain. Rejudge: versioned corrections. Profile lag: eventual consistency. Hidden test changes: immutable versions. Interview principle: persist evaluation once, derive independent read models reliably.

## 22. Technology choices and interview scope

PostgreSQL, S3, Kafka/CDC, SQS, Redis, Cassandra, optional Elasticsearch, OCI runtime registry, hardened sandbox/microVM, SSE and metrics. Start simpler when scale permits. Focus on judge trust boundary, runtime measurement, scoring correctness and idempotent user progress rather than memorizing every technology. SQL, JavaScript, Lua and Mermaid examples are illustrative and not production-tested.

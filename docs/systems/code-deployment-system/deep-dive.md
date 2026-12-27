---
status: draft
title: "CI/CD Code Deployment System — Interview Deep Dive"
tags:
  - ci-cd
  - workflow-dag
  - deployment
  - outbox
---

# CI/CD Code Deployment System — Interview Deep Dive

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button .md-button--primary }
</div>

This is our proposed multi-tenant CI/CD architecture, not the internal design of a specific vendor. All capacity figures, lease durations and rollout thresholds are illustrative.

## 1. Requirements and capacity

Support Git push/PR/tag/manual triggers, configurable DAGs, build/test jobs, artifact publication, staging and production deployments, approvals, environment variables and secrets, regional rollouts, cancellation, retries, rollback, live logs and history. Nonfunctional goals: durable state, tenant isolation, fair scheduling, reliable execution, low queue latency and safe production changes.

Assume 10,000 organizations, 100,000 applications, 1M pipeline runs/day, 10 jobs/run and 120 seconds average execution time. 10M jobs/day / 86,400 = 115.74 jobs/sec. Little's Law gives about 13,889 concurrent execution slots, or 41,667 at a sustained 3x peak. Slots are not necessarily physical servers. Size separately for CPU, memory, GPU and deployment agents. At 20 MB logs/run, raw logs reach 20 TB/day.

## 2. Architecture

```mermaid
flowchart TD
 G[Git provider] --> W[Webhook ingestion]
 W --> K[Kafka trigger events]
 K --> O[Workflow engine]
 O --> P[(PostgreSQL DAG and outbox)]
 P --> C[CDC / Debezium]
 C --> E[Kafka ready events]
 E --> S[Job scheduler]
 S <--> R[(Redis scheduling index)]
 S --> Q[Execution queues]
 Q --> B[Build and test workers]
 B --> A[Artifact registry]
 B --> O
 Q --> J[Deployment job adapter]
 J --> D[Deployment service]
 D --> DP[(Deployment state and leases)]
 D --> T[Regional controllers]
 A --> T
 T --> I[Kubernetes / VMs / traffic routing]
 I --> M[Health metrics]
 M --> D
 D --> O
```

Control plane decides what to run, admits jobs, tracks state and enforces policies. Execution plane runs isolated code and reconciles infrastructure. Logical components can share deployments initially.

## 3. CI versus CD and testing

PR checks: lint, static analysis, unit tests, integration tests with temporary dependencies, security scans. After merge, build the release artifact and validate it. Deploy exact artifact to staging for E2E, smoke and performance tests. After approval, deploy to production with progressive health checks. Some integration tests require a running application but not permanent staging. Continuous delivery may require human release approval; continuous deployment automates it.

## 4. Pipeline DAG and configuration

```yaml
name: payment-release
trigger: {branch: main}
jobs:
  unit-tests: {command: npm test}
  lint: {command: npm run lint}
  build: {dependsOn: [unit-tests, lint]}
  publish: {dependsOn: [build]}
  staging: {dependsOn: [publish], environment: staging}
  e2e: {dependsOn: [staging]}
  approval: {dependsOn: [e2e], type: manual-approval}
  production: {dependsOn: [approval], strategy: canary}
```

Illustrative configuration, not a vendor-specific executable format. Validate DAG acyclicity, pin commit and config revision, expand jobs and dependencies. Jobs with no prerequisites are READY; others WAITING. Failed prerequisites normally skip dependent jobs unless conditional cleanup/failure rules apply. Approval is durable waiting state, not a running worker.

## 5. Workflow schema

```sql
CREATE TABLE pipeline_runs (
 run_id uuid PRIMARY KEY, project_id uuid NOT NULL,
 pipeline_id uuid NOT NULL, commit_sha text NOT NULL,
 config_revision text NOT NULL, trigger_key text NOT NULL UNIQUE,
 status text NOT NULL, created_at timestamptz NOT NULL
);
CREATE TABLE job_runs (
 run_id uuid, job_id uuid, job_name text, job_type text,
 status text, remaining_dependencies int, resource_class text,
 priority int, attempt_count int DEFAULT 0, max_attempts int,
 worker_id text, lease_until timestamptz, fencing_token bigint DEFAULT 0,
 PRIMARY KEY(run_id, job_id)
);
CREATE TABLE job_dependencies (
 run_id uuid, parent_job_id uuid, child_job_id uuid,
 PRIMARY KEY(run_id,parent_job_id,child_job_id)
);
CREATE TABLE job_attempts (
 run_id uuid, job_id uuid, attempt int, worker_id text,
 status text, failure_reason text, started_at timestamptz,
 completed_at timestamptz, PRIMARY KEY(run_id,job_id,attempt)
);
CREATE TABLE outbox_events (
 event_id uuid PRIMARY KEY, run_id uuid, event_type text,
 payload jsonb, created_at timestamptz, published_at timestamptz
);
```

These are illustrative schemas; production needs foreign keys, indexes, constraints and tenant authorization. In a sharded system, global trigger uniqueness needs a separate authoritative trigger registry or deterministic routing, not just a per-shard UNIQUE constraint.

## 6. Git ingestion

Verify webhook signature, map repository to tenant/project, deduplicate provider delivery ID + pipeline trigger identity, durably ingest and publish via outbox. Manual reruns have distinct trigger IDs even for same SHA. Workflow engine creates DAG idempotently. Initial READY jobs and their outbox events are committed together.

## 7. Deep dive: how READY jobs reach workers

Example: J1 unit tests and J2 lint are prerequisites of J3 build; J4 publish depends on J3. Initially J1/J2 READY, J3 WAITING with count 2, J4 WAITING with count 1. J1 completes → J3 count 1. J2 completes → J3 count 0 and READY.

| Job | Before J2 completion | After |
|---|---|---|
| J1 | SUCCESS | SUCCESS |
| J2 | RUNNING | SUCCESS |
| J3 | WAITING (1) | READY (0) |
| J4 | WAITING (1) | WAITING (1) |
| Outbox | No J3 event | JOB_READY(J3) |

In one transaction validate current attempt/token, conditionally transition J2 to SUCCESS exactly once, decrement dependent counts and emit events for newly READY children. Concurrent parent completions serialize on child rows; consistent lock order or deadlock retries are needed. Duplicate completion cannot decrement twice.

```javascript
// Conceptual transaction; database adapter omitted.
async function completeJob(event) {
  await db.transaction(async tx => {
    const changed = await tx.markSuccessIfCurrentAttempt(event);
    if (!changed) return;
    for (const child of await tx.childrenInStableOrder(event)) {
      const remaining = await tx.decrementDependencies(child);
      if (remaining === 0 && await tx.markReadyIfWaiting(child)) {
        await tx.insertOutbox({type: 'JOB_READY', jobId: child.jobId,
          runId: event.runId});
      }
    }
  });
}
```

### Why outbox?

Direct DB update followed by Kafka publish has a crash gap. Outbox insertion is atomic with state transition. A relay publishes later. Option A: poll indexed unpublished rows using FOR UPDATE SKIP LOCKED, claim with lease, publish and mark after broker confirmation. Crash after publish can cause duplicate delivery. Option B: Debezium consumes committed WAL changes and publishes outbox events to Kafka. Monitor CDC lag and WAL retention. Do not rely on published_at for CDC progress unless a separate mechanism maintains it.

### Scheduler and Redis

Kafka JOB_READY → scheduler → resource queue (SQS/RabbitMQ) → worker. Redis optional for tenant pending queues, priority ZSETs, delayed retry timestamps, worker heartbeats and quota estimates. Scheduler chooses eligible tenants fairly, checks resource capacity and durably reserves admission before emitting execution message through an outbox. Redis is rebuildable from authoritative READY/QUEUED records. Reconciliation repairs lost scheduling indexes and stuck jobs. Polling READY rows directly is also valid for a simpler design; no need for Redis just to move jobs between queues.

### Fairness example

Tenant A has 8,000 pending jobs, B 1,500, C 500; 500 worker slots. Weighted fair scheduling and tenant concurrency quotas prevent A monopolizing all slots. Quota reservations must be atomic in an authoritative admission mechanism; release on completion or recovery. Resource-specific queues prevent GPU jobs blocking ordinary jobs. Use priority aging and backpressure.

## 8. Worker execution and recovery

Workers claim QUEUED jobs conditionally, create attempt records, increment fencing token and set lease expiry. Renew only while matching owner/token. Completion validates current attempt. Queue visibility timeout and DB lease are coordinated; acknowledge queue message only after durable claim/result as appropriate, and reconcile expired attempts. At-least-once execution is normal; do not promise exactly-once external side effects. Retry network failures with bounded exponential backoff; compilation or assertion failures normally fail. Cancellation is cooperative and must revoke stale execution authority.

## 9. Artifacts and regional distribution

Build once, deploy many: staging and production reference identical immutable digest. Binary/JAR/ZIP in S3; container manifests/layers in OCI registry; package registry for packages. Artifact metadata: artifact_id, project_id, build_job_id, commit_sha, storage_uri, digest, size, signature, created_at. Verify provenance, checksums, scans and SBOM. Use digest rather than mutable latest tag.

Regional registry replication or regional object storage provides predictable private downloads. Pull-through caches reduce replication of rarely used artifacts. CDN is useful for public immutable binaries, but not mandatory for private registry traffic. Track artifact_regions(artifact_id,region,status,verified_at). Deployment waits for AVAILABLE or uses explicitly authorized central fallback. 1,000 nodes × 500 MB = 500 GB without caching; reuse image layers and stage downloads.

## 10. Environment configuration and secrets

Store environment ID, project, config version, deployment policy, approvals and ordinary key/value configuration. Store secret references only; Vault or cloud secrets manager holds values. Pin release configuration version, define secret rotation semantics. Use short-lived workload identities and least privilege. Build workers must not have production credentials; untrusted PRs require stronger isolation, restricted egress and no privileged secrets. Sign artifacts and verify at deployment.

## 11. Why deployment is a special job

Generic workflow job J6 needs only RUNNING/WAITING_EXTERNAL/SUCCESS/FAILED. Actual rollout D501 may last hours and track regional progress, traffic, health, rollback and ownership. Create deployment idempotently by job ID; retries return same deployment. Worker can exit after durable handoff; workflow waits for durable terminal event. Deployment service is a specialized state machine, not a worker holding a thread for 45 minutes.

## 12. Deployment schema and example

```sql
CREATE TABLE deployments (
 deployment_id uuid PRIMARY KEY, job_id uuid UNIQUE, run_id uuid,
 project_id uuid, environment_id uuid, artifact_id uuid,
 previous_artifact_id uuid, strategy text, status text,
 current_stage int, fencing_token bigint, created_at timestamptz,
 completed_at timestamptz
);
CREATE TABLE deployment_locks (
 project_id uuid, environment_id uuid, deployment_id uuid,
 controller_id text, lease_until timestamptz,
 fencing_token bigint NOT NULL DEFAULT 0,
 PRIMARY KEY(project_id,environment_id)
);
```

Additional tables:

| Table | Key | Important fields |
|---|---|---|
| deployment_targets | deployment_id, region, cluster | desired digest, observed digest, status |
| deployment_steps | deployment_id, target_id, stage | traffic weight, observation deadline, health result |
| environment_releases | project_id, environment_id, target_id | stable digest, candidate digest, config revision |
| deployment_events | deployment_id, sequence | event type, payload, timestamp, actor |

Example: R101/J6 deploys ART501 (V2) to Payment production; D501 is VERIFYING at 5%, previous stable ART500 (V1). US may be successful while EU runs and Asia waits. Aggregate status follows required target policy. Keep per-target stable versions for partial regional releases. Deployment state and ownership must be colocated by target for atomic transitions.

## 13. Deployment locks, leases and fencing

Two pipeline runs can independently build V2 and V3, but must not modify the same production target simultaneously. Lock scope is actual shared infrastructure, normally project + environment. Different independent targets may deploy concurrently. Initialize durable ownership row; acquire using short conditional transaction. Never hold a DB transaction throughout rollout.

```sql
-- Acquire only a free, unblocked target; expired active releases use recovery.
UPDATE deployment_locks
SET deployment_id = :deployment_id, controller_id = :controller_id,
    lease_until = now() + interval '30 seconds',
    fencing_token = fencing_token + 1
WHERE project_id = :project_id AND environment_id = :environment_id
  AND deployment_id IS NULL
RETURNING fencing_token;
```

Check environment blocked state in same transaction. Renew every 10 seconds (example), conditional on current deployment, controller, token and unexpired lease. D502 waits durably while D501 owns target. On expiry, recover D501 with new controller and higher token, not automatically deploy D502. Recovery checks actual infrastructure. Target agent must enforce current generation and reject obsolete commands; merely checking token in PostgreSQL is insufficient. Establish new generation at target before issuing mutations; use conditional resource updates and reconcile in-flight actions. If target unreachable, pause safely.

Release ownership only after verified success or verified rollback; atomically update stable release, terminal state and outbox event. If rollback fails, retain a durable blocked state until authorized recovery. Wake next waiting release via event plus periodic reconciliation. FIFO is simple but build completion order is not commit order; reject obsolete releases using explicit release generation or ancestry policy. Latest-wins requires safe cancellation/reconciliation.

## 14. Complete deployment lifecycle

1. J6 becomes READY after tests and approval; execution adapter calls POST /deployments with job ID, target, artifact digest and policy.
2. Create D501 idempotently; J6 waits externally.
3. Acquire target ownership; record previous stable artifact and configuration.
4. Validate permissions, approval, artifact availability and compatibility.
5. Regional controller creates candidate workloads, waits for readiness and routes 5% traffic.
6. Observe version-tagged metrics for sufficient time and sample size.
7. Advance 25%, 50%, 100%, persisting desired stage before side effects and observed results afterward.
8. Final verification passes: promote stable release, release lock, publish DEPLOYMENT_SUCCEEDED through outbox.
9. Workflow engine consumes terminal event idempotently, marks J6 SUCCESS and unlocks downstream jobs.

Failure: retain ownership, set ROLLING_BACK, restore stable traffic and workload, verify recovery, mark ROLLED_BACK and release; J6 FAILED. If rollback fails, block automatic deployments and alert.

## 15. Reconciliation loop and controller crash

Desired state is persisted intent; actual state comes from Kubernetes/VM APIs and traffic router. Controller crashes after setting 50% traffic but DB observed state says 25%: new owner queries infrastructure, validates generation, reconciles to authorized desired state and restarts observation if needed. Do not blindly replay commands or assume actual state equals DB.

```javascript
// Conceptual controller; not production-ready.
async function reconcile(deployment) {
  await assertCurrentOwnership(deployment);
  const desired = await loadDesiredStage(deployment);
  const actual = await inspectTarget(deployment);
  if (!matches(desired, actual)) {
    await applyFencedIdempotentChanges(desired, actual, deployment.token);
    return;
  }
  const result = await evaluateHealthWindow(deployment);
  if (result === 'FAILED') await requestRollback(deployment);
  else if (result === 'PASSED') await advanceStageConditionally(deployment);
  // Insufficient data: pause and retry evaluation.
}
```

Reconcile periodically and on infrastructure events. Persist deadlines and conditional stage transitions. Separate desired and observed state. GitOps alternative: CI publishes artifact, updates desired-state repository; regional Argo CD/Flux agent pulls and reconciles. Argo Rollouts can manage progressive delivery. Avoid competing controllers writing same resource.

## 16. Deployment strategies

Rolling: update batches, readiness gates, maxSurge/maxUnavailable; old/new coexist. Blue-green: prepare second stack, test, switch traffic, retain old stack for rollback; shared database may still require compatibility. Canary: candidate replicas plus independently weighted traffic, e.g. 5→25→50→100%; monitor each stage. Canary evaluates release safety; A/B evaluates product outcomes and may use sticky cohorts. Traffic rollback is fast only if old capacity and data compatibility remain.

## 17. Monitoring and database migrations

Use Prometheus/OpenTelemetry metrics labeled service, environment, region and release. Compare stable and candidate error rate, p95 latency, saturation and business-critical health. Example stable 0.3% errors vs candidate 4.5%: fail policy if sufficient sample. Missing telemetry or insufficient requests: pause. Readiness alone is insufficient. Thresholds and observation windows configurable.

Expand-and-contract: add new columns while retaining old; backfill and maintain compatible reads/writes; switch application versions; remove old columns after rollback window. Irreversible migrations may require forward fix rather than rollback. Coordinate migrations across regions and shared databases.

## 18. Logs, progress and audit

Job stdout/stderr → collector → sequenced compressed S3 chunks and live stream. Object key tenant/run/job/attempt/chunk. Redact secrets, enforce tenant access, bound buffers. Structured state changes → DB outbox → Kafka → dashboard SSE/WebSocket. Dashboard loads current snapshot then resumes events with sequence/cursor and handles gaps. Audit events record approvals, lock acquisition, stage transitions and rollback. Metrics go to time-series store. Logs are not authoritative state or locks.

## 19. Failure matrix

| Failure | Handling |
|---|---|
| Duplicate webhook | Trigger idempotency |
| Duplicate completion | Conditional attempt transition |
| DB update before queue publish | Transactional outbox |
| Redis loss | Rebuild scheduling index |
| Worker crash | Lease expiry, fenced retry |
| Artifact uploaded before crash | Verify digest, idempotent publication |
| Controller crash | Recover same deployment and reconcile |
| Stale controller | Target-side fencing |
| Regional replication lag | Wait or authorized fallback |
| Monitoring unavailable | Pause rollout |
| Candidate unhealthy | Verified rollback |
| Rollback failure | Block environment, alert |

## 20. Caching and retention

Cache pipeline definitions, metadata, dashboard state, Git objects, dependency downloads, image layers and recent logs. Dependency cache key includes lockfile, OS, runtime, architecture; build cache needs all relevant inputs. Isolate caches to prevent poisoning and cross-tenant leakage. Illustrative retention: PR artifacts 7 days, successful logs 30 days, failed logs 90 days. Reference-aware artifact GC protects active, pinned and rollback releases; lifecycle policies alone cannot safely delete release artifacts.

## 21. All partitioning strategies

| Subsystem | Partition key / routing |
|---|---|
| Tenant metadata | Organization ID |
| Project definitions | Project ID |
| Git events | Repository ID |
| Workflow runs, jobs, dependencies, attempts, outbox | Run ID |
| Completion events | Run ID |
| Project run history | Project ID read model |
| Scheduler | Tenant + scheduler shard |
| Execution queues | Resource class |
| Deployment ownership and authoritative state | Project + environment / actual target |
| Regional rollout records | Deployment + region, colocated with owner |
| Audit history | Deployment ID read model |
| Artifact registry | Repository + digest |
| Regional availability | Artifact ID + region |
| Logs | Run + job + attempt + chunk |
| Metrics | Service + region + release |
| Secrets | Tenant + project + environment |
| Dashboard subscriptions | Run ID |

Different workflow runs can reside on different shards but must route to the same target coordination shard. Cross-shard handoffs use idempotent APIs and durable events, not assumed distributed transactions. PostgreSQL chosen for transactional state; high-volume logs/metrics use specialized storage. Scale via shards and bounded history.

## 22. Interview checklist

- Explain DAG scheduling with a two-parent example and atomic dependency decrement.
- Explain who reads READY events and why outbox solves dual writes; compare polling and CDC.
- Explain why Redis is optional and how tenant fairness works.
- Distinguish job, attempt, deployment, target, stage, stable release and lock.
- Explain why waiting for deployment does not occupy a worker.
- Walk through V2 and V3 competing for production, lease expiry and target fencing.
- Explain desired versus observed state after controller crash.
- Explain build once, regional replication, canary health gates and database-compatible rollback.
- Explain live logs versus structured status and all partitioning keys.

Mental model: Workflow engine decides WHAT; scheduler decides WHEN/WHERE; workers execute; artifact registry identifies WHAT is released; deployment service coordinates ownership and policy; controller reconciles infrastructure; monitoring determines whether to advance or roll back.

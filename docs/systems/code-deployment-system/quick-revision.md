---
status: draft
title: "CI/CD Code Deployment System — Quick Revision"
tags:
  - ci-cd
  - workflow-dag
  - deployment
---

# CI/CD Code Deployment System — Quick Revision

<div class="doc-switcher" markdown>
[:material-arrow-left: Overview](index.md){ .md-button }
[:material-lightning-bolt: Quick Revision](quick-revision.md){ .md-button .md-button--primary }
[:material-book-open-variant: Interview Deep Dive](deep-dive.md){ .md-button }
</div>

## Core architecture

Git webhook → Kafka → Workflow Engine → PostgreSQL (DAG + outbox) → CDC → Scheduler → Redis (optional fairness) → SQS → isolated workers.

Build workers publish immutable artifacts to S3 or an OCI registry. Deployment jobs delegate to a Deployment Service, which coordinates regional controllers, health checks and rollback. Kafka returns completion events to the workflow engine.

## CI/CD lifecycle

PR: lint, unit tests, integration tests, security scans. Merge: build and publish immutable artifact, deploy to staging, run E2E tests, approve production, progressively deploy and verify. Promote the same tested digest, not a rebuilt binary. Continuous delivery permits manual approval; continuous deployment automates release.

## Workflow orchestration

- Pipeline definition is a DAG; pin configuration and commit SHA per run.
- Jobs: WAITING → READY → QUEUED → RUNNING → SUCCESS/FAILED.
- Kahn's algorithm intuition: maintain remaining dependency count; when zero, job becomes READY.
- In one transaction mark parent successful, decrement children exactly once, mark eligible children READY and insert outbox events.
- Debezium reads committed outbox changes from WAL and publishes Kafka events. Alternatively poll indexed outbox rows with SKIP LOCKED and leases.
- Scheduler applies tenant quotas, priority and resource classes; Redis is rebuildable, not authoritative. Publish via another durable outbox when changing admission state.
- Workers claim conditionally, renew leases, report attempt ID and fencing token. Retry transient errors; avoid retrying deterministic test failures.

## Deployment is a special asynchronous job

A deployment job creates a deployment record idempotently using job ID and waits for an external result without occupying a worker. Deployment Service owns rollout policy and state; regional controller applies desired state and observes actual state.

| Table | Purpose |
|---|---|
| pipeline_runs | Execution of a pinned pipeline |
| job_runs / job_attempts | Logical job and retry history |
| job_dependencies | DAG edges |
| outbox_events | Reliable event publication |
| artifacts / artifact_regions | Digest and regional availability |
| deployments | Candidate, previous release, strategy, status |
| deployment_targets / steps | Region and rollout progress |
| environment_releases | Stable and candidate release |
| deployment_locks | Exclusive target ownership, lease, fencing token |
| deployment_events | Structured audit history |

## Deployment lifecycle

PENDING → WAITING_FOR_LOCK → DEPLOYING → VERIFYING → SUCCEEDED or ROLLING_BACK → ROLLED_BACK / ROLLBACK_FAILED.

Example: Payment production V1 → V2, canary 5%, 25%, 50%, 100%. Verify error rate, latency, readiness and sufficient traffic at each stage. On failure restore V1, verify recovery, then release ownership and mark workflow job failed. If rollback fails, block automatic releases.

## Locks and recovery

Lock by project + environment (or actual shared target). Persist ownership with 30s lease, renew every 10s (illustrative). Do not hold DB transaction throughout deployment. Second release waits durably. Expired lease permits recovery of unfinished deployment, not blind replacement. Fencing token increments on takeover; target-side agent must reject stale generations. Reconcile desired versus actual state after crashes. Release lock only after verified success or rollback. Reject obsolete releases according to release ordering policy.

## Strategies

| Strategy | Mechanism | Trade-off |
|---|---|---|
| Rolling | Replace batches | Low extra capacity; mixed-version compatibility |
| Blue-green | Switch between two stacks | Fast traffic rollback; extra capacity |
| Canary | Gradually increase candidate traffic | Controlled risk; complex metrics/routing |

Canary tests safety; A/B tests product effectiveness. Database migrations use expand → backfill/migrate → switch → contract after rollback window.

## Storage, security and scaling

PostgreSQL for transactional workflow and deployment state; S3 for logs/binaries; OCI registry for images; Prometheus for metrics; Redis for scheduling/cache; Kafka for durable events. Regional registry replication preferred for private deployments; wait for digest availability. Secrets manager with short-lived identities; no production secrets in untrusted PR builds. Isolate arbitrary code with VMs/microVMs as appropriate. Retain deployed and rollback artifacts regardless of age.

## Capacity and partitioning

1M runs/day × 10 jobs = 10M jobs/day ≈ 116 jobs/sec. At 120s average duration ≈ 13,889 concurrent slots; 3× peak ≈ 41,667. Illustrative, benchmark actual resource classes.

| Subsystem | Partition key |
|---|---|
| Workflow state, dependencies, completion events | Run ID |
| Deployment state and locks | Project + environment |
| Regional targets | Deployment ID + region (within target shard) |
| Execution queues | Resource class; tenant fairness |
| Artifacts | Repository + digest |
| Logs | Run + job + attempt + chunk |
| Git events | Repository ID |
| Project history read model | Project ID |

## Interview takeaway

Outbox solves reliable job handoff; DAG determines what runs next; scheduler determines when and where; deployment lease prevents competing releases; reconciliation safely resumes partial infrastructure changes. Logs are for observation, not locking or authoritative state.

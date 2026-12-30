# Agentic job scheduler with Pulsar delayed jobs

Status: Proposed implementation specification
Date: 2026-12-30

Architecture: [arc42 architecture and runtime views](arc42.md)

## 1. Goal and baseline

Build a Java 21 / Vert.x job scheduler that preserves the capabilities of
[spakai/agentic-job-scheduler](https://github.com/spakai/agentic-job-scheduler)
and uses Apache Pulsar for durable immediate and delayed execution. Clients must
be able to request “execute in 5 minutes,” “execute in 50 minutes,” or “execute in
7 days,” without keeping an application process or worker permit occupied during
the delay.

The baseline reviewed for this specification is the upstream
[README](https://github.com/spakai/agentic-job-scheduler/blob/main/README.md)
(blob `7769a052ff093559432565eb0968026ae3079da7`) and
[Spec 002](https://github.com/spakai/agentic-job-scheduler/blob/main/specs/002-kafka-job-scheduling.md)
(blob `1a469b856f76d8af9352582cdada2e65e4f9af1c`). The README includes later HTTP
admission and runtime hardening beyond the original Spec 002 scope. This document
defines required behavior; upstream implementation/test evidence does not prove
that the Pulsar version works.

### Capability parity

| Capability | Required Pulsar behavior |
| --- | --- |
| Immediate jobs | Omitted delay starts work as soon as capacity permits |
| HTTP admission | Separate producer-only `POST /v1/jobs` service |
| Direct publication | Sample producer and documented canonical Pulsar envelope |
| Per-job serialization | One active execution per jobId within a stable topic/key owner |
| Parallel jobs | Different jobIds execute concurrently, including within one partition |
| Independent roles | Main, retry, and HTTP processes scale separately |
| Adaptive main concurrency | Preserve process-wide limits, fairness, latency and typed dependency-pressure signals |
| Jittered retries | Fresh random 0–300-second delay per failed attempt, with separate concurrency and start-rate limits |
| Attempt budget | Decrement remainingAttempts once per failed handler execution |
| DLQ | Exhausted jobs and invalid records have bounded, sanitized dead letters |
| Bounded memory | Count/byte watermarks cover received work through confirmed source acknowledgment |
| Recovery | Persistent backlog, at-least-once delivery, safe handoff, restart/replay |
| Lifecycle safety | Drain, confirmed cancellation, stale-callback protection |
| Operations | Health/readiness, metrics, structured logs, Compose, unit/integration tests |
| Learning workflow | Small reviewed changes with requirement, test, failure and review evidence |
| New: delayed jobs | Durable not-before execution from immediate through at least 7 days |

Kafka clients, brokers, consumer groups, offset trackers, assignors, and Kafka
configuration are replaced. Preserve their safety goals using Pulsar semantics,
not by translating offsets into artificial message-number frontiers.

## 2. Scope and guarantees

- Support one-shot relative delays and absolute execution timestamps.
- Default maximum initial delay is 7 days inclusive (604800 seconds), configurable
  upward only after broker policies and capacity have been validated.
- A scheduled time is the earliest permitted handler start, not a completion
  deadline. Capacity limits, outages, and per-job serialization may make it late.
- Never intentionally start before the canonical due time. All hosts must have
  synchronized clocks; report clock skew and evaluate timing against a documented
  test-clock tolerance.
- Persist waiting work in Pulsar. Do not implement long sleeps, one local timer
  per scheduled job, a database polling scheduler, or an in-memory schedule index.
- Delivery is at least once. External side effects require handler-side durable
  idempotency using `(jobId, executionId)`; duplicates can overlap after failover.
- Preserve main/retry independence: a main execution may overlap a retry for the
  same jobId. There is no cluster-wide cross-topic mutex.

Recurring cron schedules, durable status/query APIs, cancellation or rescheduling
of already accepted jobs, exactly-once effects, automatic DLQ redrive, and live
Kafka backlog migration are outside this increment. Runtime cancellation of a
running handler remains required and is distinct from cancelling a schedule.

## 3. Architecture and Pulsar configuration

```text
HTTP API / direct producer
  -> persistent jobs.main.v2 [deliverAt = executeAt]
     -> main workers -> adaptive limiter -> registered handler
          success -> individual source acknowledgment
          failure -> retry or DLQ publication -> source acknowledgment
  -> persistent jobs.retry.v2 -> independent rate-limited retry workers
          success -> individual source acknowledgment
          failure -> same retry topic or DLQ -> source acknowledgment
  -> persistent jobs.dlq.v2 -> operator inspection
```

Use fully qualified topics under `persistent://jobs/scheduler/`:

| Topic | Partitions | Durable subscription | Key |
| --- | --- | --- | --- |
| jobs.main.v2 | 12 | job-main-v2 | Canonical jobId |
| jobs.retry.v2 | 12 | job-retry-v2 | Same jobId |
| jobs.dlq.v2 | 3 | Operator-managed | jobId or invalid-record source identity |

Provision topics and worker subscriptions before admitting jobs. New worker
subscriptions start at Earliest; restarts reuse the existing subscription cursor.
Never reset a subscription automatically. Validate partition counts and routing
configuration at startup, and keep counts fixed for this increment.

### Subscription choice and key redistribution

Native delayed delivery and per-job consumer affinity are both required.
Use durable `Key_Shared` subscriptions for both `job-main-v2` and
`job-retry-v2`. Reject incompatible subscription types at startup.
`Failover` lacks native delayed delivery and `Shared` lacks per-key affinity.
Neither is a fallback. Workers consume directly from their respective topics.

Use `KeySharedPolicy.autoSplitHashRange()` with
`allowOutOfOrderDelivery(false)`. Route by canonical `jobId` consistently
across HTTP, direct and retry producers. Keep batching disabled initially.
Any future batching must be key-based and pass the routing tests first.

When consumers join or leave, Pulsar can redistribute key hash ranges within
each partition. Unacknowledged messages can delay transfer of affected keys.
Keep local per-job gates during stable ownership. A disconnected handler can
still finish after reassignment, so external effects must remain idempotent.
Affinity applies independently to each subscription and does not impose
submission order across different due times.

### Native delayed delivery

Pulsar supports delayed delivery on Shared and Key_Shared subscriptions. Producers
set `deliverAt` to the absolute due time; `deliverAfter` is also available, but
recomputing a relative delay during publication retries would move the deadline.
Enable delayed delivery and strict delivery-time checking. TTL can expire a
delayed message before its due time, and delayed backlog affects storage quotas.
These broker constraints are documented in
[Pulsar messaging concepts](https://pulsar.apache.org/docs/4.0.x/concepts-messaging/).

Project policy: disable message TTL for main/retry subscriptions, disallow backlog
eviction, and reject/backpressure new publications when capacity is exhausted.
Configure any broker maximum delay to accept the application maximum. Use a
30-day DLQ investigation window. Retention of acknowledged messages is a separate
replay/audit policy and must not be mistaken for protection of pending jobs.
Readiness must fail for incompatible delay, subscription, or data-loss policies.

Pin a compatible supported broker/client pair during implementation. Validate
the selected delayed-delivery tracker under a seven-day backlog and broker
failover; record its memory, disk, and recovery behavior. Local Compose uses
persistent Pulsar storage and is a development deployment. Production requires
replicated broker/storage infrastructure and tested storage-failure recovery.

## 4. Scheduling and HTTP contract

Extend `POST /v1/jobs` with optional `delaySeconds` or `executeAt`, never both.
`delaySeconds` must be an integer from 0 through the configured maximum; reject
fractions, negatives, strings, overflow, and values above the maximum.
`executeAt` must be an RFC 3339 timestamp with an explicit offset, normalized to
UTC millisecond precision. Reject timestamps beyond the maximum horizon; past
timestamps are immediately eligible and retained for lateness reporting.

The API captures `acceptedAt` once when it validates the request and computes
`executeAt = acceptedAt + delaySeconds`. If both scheduling fields are absent,
`executeAt = acceptedAt`. Reuse that same absolute timestamp on every internal
publication retry. The default attempt budget remains 3.

```json
{
  "jobId": "e2be7c92-05f9-48d3-aeb2-4e695d857151",
  "executionId": "5d0d8409-4276-4ec8-8fd0-941ed977ff00",
  "jobType": "demo.echo",
  "payload": { "message": "hello after five minutes" },
  "remainingAttempts": 3,
  "delaySeconds": 300
}
```

| Request | delaySeconds | Time from acceptedAt |
| --- | --- | --- |
| Immediate | 0 or omitted | No intentional delay |
| In 5 minutes | 300 | 300 seconds |
| In 50 minutes | 3000 | 3000 seconds |
| In 7 days | 604800 | 168 hours, independent of daylight-saving changes |

Return `202 Accepted` only after Pulsar confirms publication. Response fields are
`jobId`, `executionId`, `acceptedAt`, and `executeAt`; this confirms admission,
not completion. Generate canonical lowercase UUIDs for omitted identifiers.
Return 400 for invalid input, 413 for an oversized body, 429 for local admission
capacity exhaustion, and 503 for broker unavailability/publication timeout.
Publication timeout can be ambiguous: a message may already be durable.

There is no durable HTTP request deduplication. Clients retry with the same IDs,
payload, and absolute executeAt; resubmitting delaySeconds starts a new relative
calculation. Clients needing stable scheduling through an ambiguous response
should supply executeAt on their first request. A new logical invocation uses a
new executionId.

Keep `/health/live`, `/health/ready`, and `/metrics`. The HTTP role deploys no
consumer or handler and shares no worker permits. TLS, authentication, tenant
authorization, and Pulsar credentials are deployment requirements; do not expose
an unauthenticated demo API publicly.

## 5. Canonical message contract

Use schemaVersion 2 and v2 topic names because scheduling fields and source
identities are incompatible with upstream strict v1 validation.

```json
{
  "schemaVersion": 2,
  "jobId": "e2be7c92-05f9-48d3-aeb2-4e695d857151",
  "executionId": "5d0d8409-4276-4ec8-8fd0-941ed977ff00",
  "jobType": "demo.echo",
  "payload": { "message": "hello" },
  "remainingAttempts": 3,
  "acceptedAt": "2026-12-29T06:00:00.000Z",
  "executeAt": "2026-12-29T06:05:00.000Z"
}
```

Direct producers supply the canonical timestamps and message key, and set Pulsar
delivery metadata to executeAt for future jobs. Provide one shared producer
library to implement validation, routing, and schedule normalization consistently.
Validate the initial horizon relative to acceptedAt, not worker receive time;
an old overdue message remains valid on replay. Workers also validate delivery
metadata against the envelope to detect producer mistakes.

Retain upstream validation: canonical UUIDs, key/jobId equality, registered
jobType of 1–128 characters, object payload, remainingAttempts 1–100, strict JSON
types, no duplicate properties/unknown fields/trailing content, valid UTF-8,
256 KiB main and 512 KiB internal record limits, bounded nesting and numeric
tokens. Reject legacy maxAttempts and ambiguous scheduling aliases. Validate
routing using the chosen Pulsar router rather than Kafka's partition algorithm.

Retry envelopes contain schemaVersion, normalized job, attempt, handoffId,
originalSource, failedSource, errorCode, and retryAt. Source identity contains
the full Pulsar topic and Base64-encoded serialized MessageId; it has no Kafka
offset. Preserve originalSource across retries. Derive a stable handoffId from
the failed source identity and next logical attempt using a documented canonical
encoding and a standard hash. Preserve job identity, payload, and initial
executeAt. Do not recursively wrap retry envelopes.

## 6. Eligibility, ordering, and execution

The worker checks the due timestamp immediately before handler invocation, even
when broker metadata was valid. If an early delivery occurs, do not run the
handler, consume an attempt, or hold a handler permit. Republish the same logical
record with its original absolute due time, acknowledge the source only after
publication succeeds, and emit a timing/configuration alert. This recovery path
must remain bounded; repeated early delivery makes the worker unready.

For retries, effective eligibility is `max(job.executeAt, retryAt)`. Waiting jobs
remain in Pulsar until eligible; a seven-day job must not create a seven-day
application timer or consume the retained-work window before delivery.

Serialize runnable deliveries for the same jobId within each topic under stable
ownership. Delayed messages can be overtaken by later immediate or earlier-due
messages with the same key. Submission order is therefore not an execution-order
promise across different due times. Equal-time jobs follow observed delivery
order locally; there is no global total order. Test this explicitly to ensure a
future job does not block due jobs for the same key or unrelated keys.

Each worker process has one consumer-owner Vert.x context and an execution pool
of `min(WORKER_CONCURRENCY, 4)` event-loop verticles. Marshal callbacks to the owner
context. Handlers return promptly with a Future and offload blocking work to a
bounded executor. Allocate permits only to runnable lane heads and fairly rotate
eligible lanes across partitions.

## 7. Acknowledgment, retry, and failure handling

Use individual acknowledgments. A completed message may be acknowledged while
another message in that partition remains unfinished. Do not use cumulative
acknowledgments or port Kafka's contiguous-prefix commit algorithm.

On handler success, acknowledge the source. On handler failure, decrement
remainingAttempts exactly once; publish retry when positive or DLQ when zero,
then acknowledge the source only after the destination publication succeeds.
A failed send retries the same encoded handoff without rerunning the handler or
decrementing the budget again. Preserve the jobId gate through pending handoff;
release the handler permit only when the handler actually stops.

After each failed handler attempt with remaining budget, sample a fresh uniform
random integer `retryDelaySeconds` from 0 through 300 inclusive and compute
`retryAt = failureTime + retryDelaySeconds`. Set Pulsar `deliverAt` to retryAt.
Zero means immediately eligible; otherwise execute as soon as that timestamp,
worker capacity, the per-job gate, and retry rate limits permit. This is bounded
random jitter, not exponential backoff or a guaranteed start within five minutes.

Sample once when constructing a logical handoff and retain the resulting retryAt
in its encoded envelope. Publication failures must resend the same handoff and
timestamp, without resampling or moving the deadline. If publication succeeds
after retryAt, the retry is immediately eligible. A subsequent failed handler
attempt samples a new delay independently. Crash/replay can reconstruct a handoff
with a different sample because no durable handoff deduplication store exists.

Never reapply the original 5-minute/50-minute/7-day delay on retries. For example,
a job due seven days after admission that fails at its first execution and draws
42 seconds becomes retry-eligible 42 seconds after that failure, not seven days
later. Merely receiving a job or encountering a broker publication failure does
not create a new handler attempt or a new retry delay.

Retries retain the upstream capacity defaults of two concurrent handlers and one
start per second per process, burst one; scaling processes increases aggregate
limits. These limits may delay actual execution beyond retryAt.

All handler failures, including permanent failures and confirmed timeouts, use
the remaining-attempt budget. Invalid records go directly to DLQ without a
handler invocation. A main budget of 3 produces main 3, retry 2, retry 1, then
DLQ 0. Validate `attempt >= 2` and `attempt + remainingAttempts - 1 <= 100` on
retry input. Broker redelivery and failed publication do not themselves consume
logical attempts. Do not enable automatic broker retry/DLQ policies that bypass
this application budget.

Disable acknowledgment timeout initially to avoid redelivery during a legitimate
long-running handler; recover abandoned work by closing/disconnecting consumers.
Never negative-acknowledge work while its handler may still be running.
Retain acknowledgment-pending accounting until the chosen client confirms the
acknowledgment operation; configure acknowledgment receipts and verify their
behavior with the pinned client. Failed acknowledgments retain bounded state.

A crash after handler success or destination publication but before source
acknowledgment can replay the handler or duplicate the handoff. No transaction
spans an external handler and Pulsar. Attempt budgets bound a logical chain, not
all physical invocations under replay.

DLQ output includes identity where valid, attempt, sanitized reason, time,
handoffId, source coordinates, and the valid exhausted job. Malformed/oversized
input produces only a bounded byte sample and hash. Logs never include payloads,
credentials, raw parser exceptions, or arbitrary dependency URLs.

## 8. Capacity, lifecycle, and recovery

Main concurrency starts at 16, with bounds 1–128. Preserve five-second adaptive
windows, a 20-completion sample floor, a configurable one-second p95 target,
halving on pressure and gradual recovery. Preserve typed UNAVAILABLE/TIMEOUT
dependency signals, bounded registered dependency labels, and separate toggles
for latency and external-pressure triggers. Decreasing limits stops new starts;
it does not cancel active work. Measure handler duration separately from delay
and queue wait so seven-day schedules do not look like slow handlers.

Bound application-retained work to 1000 records or 16 MiB per process, including
queued, running, handoff-pending, and acknowledgment-pending records. Stop receiving
at either high watermark; resume only below both 50% watermarks. Bound Pulsar
receiver queues, pending receives, producer queues, and executor queues separately
and include their overshoot in the process memory budget. Never discard a record
to free capacity. Future broker-held jobs are not runnable backlog for adaptive
limit increases.

Default handler timeout is 30 seconds. Request cooperative cancellation and wait
for its Future to settle before releasing the gate or handing off a timeout.
Unconfirmed cancellation remains stuck, retains capacity, and leaves the source
unacknowledged. A null Future is a handler-contract violation, not success.

On shutdown stop intake and drain for up to 30 seconds while execution verticles
remain available. Acknowledge only safely completed work, then close clients.
On consumer replacement, invalidate the old local generation and reject stale
callbacks. Key movement and reconnects require Pulsar-specific tests; Kafka
rebalance test results cannot establish these guarantees.

Broker outages must not erase accepted waiting jobs. After recovery, overdue
jobs run subject to normal limits rather than being dropped or restarting their
relative delay. A lost subscription or deleted storage is an operational incident,
not a reason to silently reset to Latest. Document restore and replay procedures.

## 9. Observability and deliverables

Provide metrics for accepted immediate/delayed jobs, broker scheduled backlog,
eligible backlog, oldest overdue age, start lateness (`startedAt - executeAt`),
early-delivery violations, active handlers, retained records/bytes, current main
limit, retry starts, handoff/acknowledgment failures, DLQ counts, reconnects, and
stuck cancellation. Report expected waiting time separately from overdue work.
Use bounded labels; keep job IDs and message IDs in structured logs only.

Deliver Maven/Java 21 sources, pinned dependencies, Dockerfile, persistent Compose
services, explicit provisioning, sample producer, controlled demo handler,
README/runbooks, and CI. Include HTTP and direct-producer examples for all three
requested delays, immediate jobs, retries, DLQ, scaling, and restart/replay.
Document delay policies, storage sizing, and the difference between local demo
durability and production guarantees. Estimate steady scheduled backlog as
arrival rate multiplied by average delay, then budget payload, replication,
tracker, retry, and outage headroom.

Retain the upstream GH-600 learning approach through scoped task records with
acceptance IDs, actual commands/results, review findings, and unresolved gaps.
Clearly distinguish planned tests from executed evidence. No AI model is required
in the job execution path.

## 10. Acceptance criteria

| ID | Required evidence |
| --- | --- |
| A01 | Immediate jobs work through HTTP and direct publication; 202 follows broker acknowledgment |
| A02 | 300, 3000, and 604800-second requests normalize to exact due timestamps without overflow |
| A03 | Real Pulsar delayed messages never invoke handlers early within documented clock tolerance |
| A04 | An immediate/earlier-due message overtakes a seven-day message, including for the same jobId |
| A05 | Future jobs consume no handler permits or application-retained slots before broker delivery |
| A06 | Same-job handlers serialize under stable ownership; different jobs run concurrently; main/retry overlap is documented |
| A07 | Success acknowledges only its message; an unfinished sibling remains replayable |
| A08 | Failure budget progresses 3 -> 2 -> 1 -> 0; each failed attempt with budget draws uniform integer jitter in [0, 300] seconds; zero is immediately eligible, 300 waits five minutes, and original schedule delay is never reapplied |
| A09 | Failed retry/DLQ send retains source and retries identical handoff without rerunning handler; retryAt is unchanged, jitter is not resampled, and overdue publication is immediately eligible |
| A10 | Crash after success/handoff but before acknowledgment demonstrates permitted duplicates with stable identities |
| A11 | Broker/worker restarts preserve due times and delayed backlog; overdue work resumes without resetting delay |
| A12 | Wrong key/routing, malformed/oversized input, unknown fields, invalid delay, and conflicting scheduling fields are rejected or bounded-DLQ routed |
| A13 | Adaptive limits react to handler latency/dependency pressure, excluding intentional waiting time |
| A14 | Count/byte bounds and client buffers remain bounded during overload and acknowledgment/publication outages |
| A15 | Confirmed cancellation permits handoff; unconfirmed cancellation retains gate and source |
| A16 | Scaling/reconnection/key transfer suppress stale local callbacks and expose replay limitations |
| A17 | Unsafe TTL, eviction, maximum-delay, and subscription settings fail readiness or provisioning checks |
| A18 | Compose demonstrates independent HTTP/main/retry roles, persistence, DLQ, and all delay examples |
| A19 | Ambiguous HTTP timeout and duplicate submission preserve documented at-least-once semantics |
| A20 | Scheduled/eligible backlog and lateness metrics distinguish healthy waiting from overdue work |
| A21 | Verify both subscriptions use ordered Key_Shared auto-splitting. Reject Shared, Failover and Exclusive configurations. Confirm same-key affinity and concurrent processing of different keys on one partition. |
| A22 | Add and gracefully remove consumers with an unacknowledged message on a moving key. Verify ordered handoff for immediately eligible messages, progress on unaffected keys and no lost work. Record handoff latency. |
| A23 | Kill the active key owner before acknowledgment. Verify redelivery with stable identities, stale-callback protection and duplicate-safe test effects. Delayed main and jittered retry messages retain their published due times through redistribution and never start early within clock tolerance. |

Use injected clocks and an injectable random source for unit tests of seven-day
arithmetic, retry jitter endpoints, fresh sampling after subsequent handler
failures, and stable retryAt across publication retries. Verify that a seven-day
job failing when due uses only the sampled 0–300-second retry delay. Use short
real delays for routine Testcontainers integration tests;
advancing an application fake clock does not advance a live broker clock.
Run actual five-minute and fifty-minute end-to-end checks, plus a seven-day soak
with worker/broker restarts and recorded admission, due, and start timestamps.
Accelerated tests are useful but must not be reported as a completed seven-day
durability test. Set an initial healthy-demo target of p99 start lateness below
five seconds under explicitly recorded available capacity; overload/outages are
measured separately and do not have a hard real-time guarantee.

`mvn test` covers deterministic contracts. `mvn verify` runs Docker-backed Pulsar
tests and fails clearly if Docker is unavailable. CI publishes test reports and
build artifacts; longer timing/soak runs retain separate evidence. Implementation
acceptance requires these results, not merely the existence of this specification.

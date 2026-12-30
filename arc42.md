# Pulsar delayed-job scheduler — arc42 architecture

**Proposed design · 2026-12-30** · [Requirements and acceptance criteria](spec.md)

Pulsar holds scheduled jobs until they become eligible. Java 21 workers use
Vert.x to decide which eligible jobs can start safely. This separation lets a
seven-day job wait through a worker restart without occupying a handler slot.
The repository currently contains design documents. All verification below is planned.

## 1. Introduction and goals

| Stakeholder | Question | Design commitment |
| --- | --- | --- |
| Producer team | What does acceptance guarantee? | HTTP 202 follows confirmed publication. It carries the job identity and absolute due time. |
| Handler team | Can the same effect happen twice? | Delivery is at least once. Handlers protect effects with a durable idempotency key. |
| Operations | Why is a job late? | Measure scheduled waiting, eligible queue age and handler duration separately. |
| Platform team | What survives a restart? | Persistent topics and durable subscriptions preserve pending work and absolute deadlines. |

## 2. Constraints

- Support immediate requests and one-shot delays through 604800 seconds inclusive.
  The due time is the earliest permitted start. Capacity can delay it further.
- Keep waiting work in Pulsar. No polling database, per-job application timers
  or sleeping handlers are required.
- Use durable `Key_Shared` subscriptions for both worker roles. Keep partition
  counts fixed. Synchronize host clocks and declare clock tolerance in test evidence.
- Recurring jobs, schedule cancellation, status queries and automatic dead-letter
  redrive are outside scope. Runtime cancellation of a stuck handler remains required.

## 3. Context and scope — C4 system context

```mermaid
flowchart LR
    caller["External system · Calling service"]
    scheduler["Software system · Delayed-job scheduler"]
    target["External system · Business dependency"]
    ops["Person · Operator"]
    caller -->|"Submits via HTTP or Pulsar"| scheduler
    scheduler -->|"Invokes an idempotent operation"| target
    ops -->|"Inspects health, metrics and dead letters"| scheduler
```

The caller supplies a stable `executionId` for one logical invocation and a
`jobId` for routing. A new invocation of the same job uses a new execution ID.
The downstream system owns the durable effect boundary. The scheduler cannot
atomically commit an external effect and a Pulsar acknowledgment.

## 4. Solution strategy

Normalize relative delays once at admission. Carry the resulting UTC timestamp
in the envelope and set Pulsar `deliverAt` for future work. A second eligibility
check immediately before invocation protects against early delivery. Independent
retry capacity limits how much a failing dependency can affect fresh work.

The design preserves the upstream Kafka worker's safety goals. Pulsar redistributes
key hash ranges and tracks individual acknowledgments. The application needs
neither a partition commit frontier nor a partition-wide execution lock.

## 5. Building blocks

### C4 container view

```mermaid
flowchart LR
    caller["Calling service"]
    direct["Direct producer"]
    api["HTTP admission · Vert.x"]
    subgraph broker ["Apache Pulsar · persistent topics"]
        mainTopic[("jobs.main.v2")]
        retryTopic[("jobs.retry.v2")]
        dlq[("jobs.dlq.v2")]
    end
    main["Main workers · Vert.x"]
    retry["Retry workers · Vert.x"]
    caller -->|"POST /v1/jobs"| api
    api -->|"Publishes normalized job"| mainTopic
    direct -->|"Publishes same contract"| mainTopic
    mainTopic -->|"job-main-v2"| main
    main -->|"Schedules retry"| retryTopic
    retryTopic -->|"job-retry-v2"| retry
    retry -->|"Schedules next attempt"| retryTopic
    main -->|"Invalid or exhausted"| dlq
    retry -->|"Invalid or exhausted"| dlq
```

All topics use `persistent://jobs/scheduler/`. Main and retry each have 12
partitions and an independent durable subscription. The operator-managed DLQ
has 3 partitions. HTTP and direct publishers share validation and routing code.
The HTTP process owns no consumers or handler permits.

### C4 component view — one worker process

```mermaid
flowchart TD
    owner["Consumer owner · one Vert.x context"]
    validator["Envelope, key and routing validator"]
    lanes["Per-job queues · fair selection across partitions"]
    limit["Main adaptive limit or retry rate limit"]
    executor["Due-time guard and handler pool"]
    handoff["Retry and DLQ publisher"]
    ack["Individual acknowledgment tracker"]
    owner -->|"Receives within watermarks"| validator
    validator -->|"Valid"| lanes
    validator -->|"Invalid"| handoff
    lanes -->|"Runnable head"| limit
    limit -->|"Admits"| executor
    executor -->|"Success"| ack
    executor -->|"Failure or early delivery"| handoff
    handoff -->|"Destination confirmed"| ack
    ack -->|"Receipt releases retained capacity"| owner
```

Early delivery returns to the original topic with its unchanged due time.
The owner serializes state changes and checks callback generations. Up to
`min(WORKER_CONCURRENCY, 4)` event-loop verticles invoke asynchronous handlers.
Blocking operations use a bounded executor. The owner retains the job gate
through pending handoff and releases execution capacity only after the handler stops.

## 6. Runtime view

### Admission, execution and retry

```mermaid
sequenceDiagram
    participant C as Caller
    participant A as HTTP admission
    participant P as Pulsar
    participant M as Main worker
    participant R as Retry worker
    C->>A: Submit job with delaySeconds 300
    A->>P: Publish main with absolute executeAt
    P-->>A: Publication confirmed
    A-->>C: 202 with IDs and timestamps
    P->>M: Deliver eligible main record
    M->>M: Check due time and invoke handler
    alt Success
        M->>P: Acknowledge main record
    else Failure with budget remaining
        M->>M: Decrement budget and sample jitter once
        M->>P: Publish retry with absolute retryAt
        P-->>M: Retry publication confirmed
        M->>P: Acknowledge main record
        P->>R: Deliver eligible retry
        R->>R: Check eligibility and invoke within limits
        R->>P: Acknowledge retry on success
    else Exhausted
        M->>P: Publish sanitized dead letter
        P-->>M: DLQ publication confirmed
        M->>P: Acknowledge main record
    end
```

For example, admission at 10:00 UTC with a five-minute delay sets `executeAt`
to 10:05. A failure at 10:05:08 with a 42-second jitter draw sets `retryAt`
to 10:05:50. If publication finally succeeds at 10:06, the retry is already
eligible. Its worker still checks `max(executeAt, retryAt)` and available capacity.

### Failure and recovery boundaries

| Interruption | Required behavior |
| --- | --- |
| HTTP publication times out | Return 503. Publication may have succeeded. Reuse both IDs, payload and absolute deadline on resubmission. |
| Broker delivers early | Skip invocation and attempt consumption. Republish with the original deadline before acknowledging. Alert and fail readiness on repeated violations. |
| Retry or DLQ send fails | Keep the source unacknowledged. Resend the same encoded handoff without another handler call or jitter draw. |
| Crash after effect or publish, before acknowledgment | Redelivery can repeat the effect or handoff. Preserve identities. A reconstructed retry may draw new jitter. |
| Handler timeout | Request cancellation after 30 seconds. Until settlement, retain the gate, permit and source. Never negatively acknowledge a possibly running handler. |

### Key redistribution

Adding a consumer can move a subset of key hash ranges. With ordered handoff,
unacknowledged deliveries can delay transfer of affected keys. Test a moving
key alongside an unaffected key to distinguish handoff latency from general
backpressure. On disconnect, invalidate stale local callbacks. A former owner's
external operation may still finish after another worker receives the record.

## 7. Deployment view

| Environment | Deployment and recovery requirements |
| --- | --- |
| Local Compose | Persistent Pulsar storage and separate HTTP, main and retry processes. Exercise restarts against retained volumes. |
| Integration | Pin broker and Java client versions. Use Testcontainers and real broker time for delivery and redistribution tests. |
| Production target | Replicated broker and storage infrastructure. Scale each role independently. Validate storage failure recovery and seven-day tracker capacity before rollout. |

Provision durable subscriptions at Earliest before admission. Restart with the
existing cursors. Validate routing, subscription type, strict delayed delivery,
maximum delay, disabled message TTL and non-evicting backlog policies before
readiness. Backpressure publishers when storage fills. Never automatically reset
a missing cursor. Drain workers for up to 30 seconds before closing clients.

## 8. Cross-cutting concepts

| Control | Default and scope |
| --- | --- |
| Main concurrency | Start at 16 per process, range 1–128. Use five-second windows, at least 20 completions and a one-second p95 handler target. Halve on pressure and recover gradually. |
| Retry capacity | Two concurrent handlers and one start per second per process, burst one. Replicas multiply this limit. |
| Retained work | Pause at 1000 records or 16 MiB per process. Resume below both 50% thresholds. Include pending sends and acknowledgments. Bound client and executor buffers separately. |
| Retry policy | Default budget 3. Each failed execution with budget left draws uniform integer jitter from 0 through 300 seconds. Transport retries do not spend attempts. |
| Routing | Canonical jobId, consistent routing, automatic hash-range splitting, out-of-order handoff disabled. Disable batching initially. Only key-based batching may be considered after routing tests. |
| Diagnostics | Expose health, readiness and metrics. Bound labels and sanitize DLQ reasons. Exclude payloads, credentials and raw parser errors from logs. |

Record scheduled and eligible backlog separately. Track oldest overdue age,
handoff latency, redeliveries, acknowledgment failures and handler duration.
Report initial start lateness against `executeAt` and retry lateness against
effective eligibility. Intentional waiting must never inflate handler latency.

## 9. Architecture decisions

| Decision | Reason and trade-off |
| --- | --- |
| Native broker delay with Key_Shared on both paths | Combines delayed delivery and key affinity. A busy key can still limit throughput. |
| Serialize by job within a stable subscription owner | Distinct jobs can run concurrently in one partition. Main and retry can overlap for the same job. |
| Individual acknowledgment after durable handoff | An unfinished sibling remains replayable. A crash between publication and acknowledgment can duplicate the destination message. |
| Absolute deadlines | Repeated sends preserve eligibility. Clock synchronization becomes a deployment dependency. |

## 10. Quality requirements

Use the [acceptance matrix](spec.md#10-acceptance-criteria) as the release checklist.

| Concern | Planned evidence | Criteria |
| --- | --- | --- |
| Timing and admission | Test immediate, 300 s, 3000 s and seven-day schedules. Show earlier-due jobs overtaking future jobs on the same key. | A01–A05, A19 |
| Delivery safety | Inject failed sends, lost acknowledgments, malformed inputs, cancellation and replay. Compare identities and budgets. | A06–A10, A12, A15 |
| Recovery and capacity | Restart brokers and workers during the soak. Saturate both watermarks and verify recovery, readiness and backlog metrics. | A11, A13–A14, A17–A18, A20 |
| Redistribution | Add, drain and kill consumers with work in flight. Record ownership changes, duplicate effects, unaffected-key progress and due-time violations. | A16, A21–A23 |

## 11. Risks and technical debt

- **Storage sizing.** Estimate waiting jobs as arrival rate times mean delay.
  Measure payload size, replication, tracker memory, outage headroom and the
  30-day DLQ investigation window before choosing quotas.
- **Duplicate effects.** Demonstrate durable handler idempotency under crash
  and concurrent replay. An in-process gate alone cannot establish this guarantee.
- **Client behavior.** Verify acknowledgment receipts, disabled acknowledgment
  timeout, disconnect recovery and ordered key transfer with the pinned versions.
- **Timing evidence.** Injected clocks test arithmetic only. Record real admission,
  due and invocation timestamps, host skew and restart times during the seven-day soak.

## 12. Glossary

| Term | Meaning |
| --- | --- |
| `jobId` | Routing key and scope of local serialization. |
| `executionId` | One logical invocation, preserved across attempts and client retries. |
| `handoffId` | Stable identity derived from the failed source and next logical attempt. |
| `executeAt` / `retryAt` | Original earliest start / earliest retry time. |
| DLQ | Dead-letter topic for invalid records and exhausted attempts. |

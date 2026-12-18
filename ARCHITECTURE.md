# System design for 500,000 metric samples per second

**Challenge 3 · Architecture proposal · Abhijeet Padwal**

If the metrics database stops accepting writes at 10:00 and checkout starts failing at 10:05, the on-call engineer should still get a page. The design makes that possible by evaluating critical rules on a separate stream before any sampling or database write. A dashboard may have gaps. A missing sample must never count as a healthy checkout.

[Repository](README.md) · [Run the outage model](#reproduce-the-outage) · [Failure tests](#acceptance-tests)

## Service contract

| Question | Design target |
| --- | --- |
| What arrives? | 500,000 metric samples/s **plus** 50,000 log records/s sustained. Allow 2× bulk input for 60 s. Count histogram samples by encoded bytes as well as records. |
| What must survive? | Every valid P0 transition durably recorded by an enrolled source, plus the bounded inputs of every registered P0 rule. No intentional P0 shedding. |
| What is the latency objective? | p99 under 30 s from a qualifying input window closing or an explicit event being recorded to notification provider acceptance, including during a 30 min bulk storage outage with a functioning P0 path. Human response is separate. |
| What if paging fails? | Retain and retry for at least 24 h within the envelope below. Expect at-least-once transport and possible duplicate notifications. Latency objective suspended during total provider failure. |
| What can degrade? | P1 operational history, then dashboard resolution and diagnostics according to the policy below. Report every reduction by reason and class. |

Assume one region, three availability zones, one zone failure at a time, and independent notification connectivity. No finite buffer can cover unbounded outages. Region destruction, simultaneous loss of the only local journal and its source before replication, and faults that prevent instrumentation from emitting data are outside the guarantee.

## Production architecture

The following topology describes the proposed deployment. The [local walkthrough](poc/README.md) exercises the same separation with a smaller failure boundary.

| Decision | Docker implementation | Production proposal |
| --- | --- | --- |
| Isolation | Two networks and two single-broker clusters on one host | Separate node pools and clusters across three zones |
| Source trust | One synthetic checkout service and a SQLite journal | Authenticated enrolment, quotas, persistent source journals |
| Cardinality | Six gauge names, bounded hosts and fixed log labels | Per-tenant series and creation budgets, fair scheduling |
| Feedback | Writer heartbeats, record age, shared filesystem and gateway RSS | Direct broker and partition measurements, independent disk budgets |
| Evaluation | Six sequential buckets per run, coverage events on observed gaps | Event-time replay, late arrivals, source tracking and independent canaries |
| Notification | SQLite, one Alertmanager and local webhook | Replicated ledger and independent providers |


```mermaid
flowchart TD
  S["Instrumented workloads and probes"] --> C["Dedicated P0 exporter and disk journal"]
  S --> B["Bulk OTLP agents"]
  C --> G["Authenticated P0 gateways"]
  G --> K["P0 Kafka across three zones"]
  K --> R["Stateful rules and direct alerts"]
  R --> O["Replicated alert outbox"]
  O --> D["Dispatchers"]
  D --> P["Primary and fallback pagers"]
  B --> A["Quota and schema checks"]
  A --> F["Sampling and rollups"]
  F --> Q["Bulk Kafka"]
  Q --> M["Metric writers to Mimir"]
  Q --> L["Log writers to Loki"]
  Q -.-> H["Pressure controller"]
  M -.-> H
  L -.-> H
  H -.-> F
  W["External watchdog"] -.-> P
```

Use Kubernetes with separate node pools, service identities, load balancers, network budgets, disks and Kafka clusters for critical and bulk traffic. Spread replicas by zone. Keep P0 capacity reserved on non-preemptible nodes. A second topic on the same saturated broker would still compete for disk and network. The cost of a small independent cluster buys a predictable failure boundary.

The gateways, pressure controller and alert outbox protocol are proposed application components. Standard collectors handle bulk transport. An external watchdog expects a synthetic event to traverse the critical path and reach an independent receiver every 30 s. Two missed receipts trigger a separate escalation. It must work with the dashboard and both bulk stores offline.

## How a checkout failure becomes a page

1. **Define the signal at the source.** A versioned rule registry binds workload identity to allowed event types, dimensions, rates and owners. For checkout, emit 10 s delta counts of attempts and failures by service and region, including zero buckets. An approved fatal log also produces a compact event before log filtering. Never infer P0 solely from a sampled log. Reject unknown rules at deployment. Client-supplied severity alone grants no priority.
2. **Persist before sending.** The critical exporter assigns a stable source ID, boot epoch and monotonic sequence, then appends and syncs a checksummed local journal on persistent storage. Use dedicated workers and a separate endpoint. Delete only contiguous acknowledged entries. Retry ambiguous sends with the original IDs and jitter. Enforce a 1 KB encoded critical record maximum through the schema. Leave verbose evidence on the bulk path.
3. **Acknowledge replication.** Gateways authenticate with mTLS, validate against a cached signed registry and produce keyed by tenant, rule and scope. Use replication factor 3 across zones, minimum 2 in-sync replicas, all-replica acknowledgements, idempotent producers and disabled unclean leader election. Return success only after the replicated write. With fewer than two replicas, pause acknowledgements and spool at sources. A lost acknowledgement can duplicate an event.
4. **Evaluate independently.** A Kafka Streams application uses transactional state changes, input offsets and output together. Deduplicate source sequences before counting, retain a bounded gap bitmap and request replay on gaps. Partition by rule scope, with fixed partial aggregates for hot scopes. Direct events bypass window waits. For checkout, fire when failures exceed 5% of at least 100 attempts in a rolling minute, checked every 10 s with 5 s lateness allowance. Keep recent event-time buckets and recompute on late data. A missing expected source emits a coverage incident and blocks automatic resolution. Replay from retained offsets for older gaps. Resolve after three complete healthy evaluations.
5. **Deliver and reconcile.** Write transitions to a separate replicated Kafka topic in the critical cluster. A dispatcher persists pending transitions in a replicated state store before committing consumption, then schedules retries per incident in order. Use a stable incident key plus transition sequence for provider idempotency. Persist provider receipts before removing pending entries. Fail over on timeout after 5 s. A crash after external acceptance can cause a repeat. Group repeated firings but preserve every transition, including a resolution during an outage. Never let one failed tenant block another.

Budget the 30 s target as 5 s lateness, 3 s transport, 4 s evaluation, 3 s dispatch queue, 10 s provider attempts and 5 s margin. Measure end to end. The one-minute rule window precedes this budget.

## Controlling bulk traffic

Agents batch up to 256 KiB or 200 ms. Gateways derive tenant from identity, cap decoded requests at 1 MiB, allow at most 24 labels per series and reject oversize fields before building indexes. Account for bytes, samples, active series and new series/s separately. Hash tenant and series to stable owners. Enforce both per-tenant and process-wide limits.

For a starting tenant tier allow 100,000 active series with 15 min idle expiry and 500 new series/s. Preallocate bounded maps. Refuse excess new keys while continuing existing keys. Route templates replace raw URLs at instrumentation. Keep request IDs in redacted log bodies rather than index labels. Never merge unrelated cumulative counters by deleting labels. Bound log streams by service, region and severity. Use weighted fair queues so one tenant cannot exhaust all writer slots.

### Feedback loop

Every 5 s, independently for logs and metrics, take the worst of broker disk use, oldest undelivered age, writer rejection rate and local memory. Use the worst shard for the affected route. Publish a versioned policy with a 15 s lease. Gateways enforce stricter local limits immediately. A stale lease forces at least Red. Falling behind must reduce admitted bytes even if the controller fails.

| State | Enter on any condition | P1 operational data | P2 dashboard data | P3 diagnostics |
| --- | --- | --- | --- | --- |
| Green | All healthy | Full | Full | Full |
| Amber | Disk ≥60%, lag ≥30 s, rejects ≥1% or memory ≥65% | Full | 10 s rollups, sample 50% of logs | Keep 10% |
| Red | Disk ≥75%, lag ≥120 s, rejects ≥5% or memory ≥75% | Full within quota | 60 s rollups, sample 10% of logs | Drop |
| Emergency | Disk ≥85%, lag ≥300 s, no progress for 15 s with backlog, or memory ≥85% | Keep within residual budget | Drop | Drop |

Escalate on the first qualifying observation. Measure rejection fractions over 30 s. On recovery require disk below 55%, lag below 15 s, rejects below 0.5%, memory below 60% and successful writes for 120 continuous seconds. An idle writer must report a fresh heartbeat and an empty queue. Relax one level per 120 healthy seconds. At 90% disk or a full local queue, stop bulk admission even for P1. Reserve remaining space for in-flight data and segment cleanup. Track intentional loss with bounded counters and expose coverage gaps to queries.

For gauges preserve count, sum, minimum, maximum and last with timestamp. Convert counters to reset-aware deltas per source before summing. Merge compatible histogram buckets before computing quantiles. Emit rollups under distinct names with resolution metadata. Hash log event IDs for repeatable sampling and attach the inclusion probability. Rollups can save almost nothing for one-off series. Enforce hard byte ceilings after aggregation and evict low-priority windows first.

Bulk Kafka has separate log and metric topics. Commit writer offsets after sink acceptance, preserve series order and tolerate replay duplicates. Pause partitions on throttling, respect retry delays and use bounded exponential backoff with jitter. Quarantine malformed records in a capped store. Report deliberate OTLP partial rejections separately from retryable whole-request failures. Cap agent retry time and disk use to prevent replay storms. Kafka retention can delete unread data, so monitor oldest offsets and rotate closed segments independently of consumer progress.

## Capacity and failure boundaries

At 500,000 samples/s, a new request ID per sample could create 30 million distinct series in one minute. Enforce schema limits before indexing. A numeric sample rate alone cannot predict memory use. Track the number of active series and the rate at which new ones appear.

The example tiers below assume enough enrolled tenants to carry the aggregate workload. The hot key in the lab would concentrate all checkout traffic in one partition. At scale, hash by tenant and series for metrics and by tenant and stream for logs. Keep partition ownership stable during replay. Measure required partition throughput with the hottest observed key distribution.


All figures are sizing assumptions in decimal units unless marked MiB. Validate with representative payloads before rollout. No compression credit.

| Resource | Calculation | Starting allocation |
| --- | --- | --- |
| Bulk ingress | 500k × 100 B + 50k × 600 B = 80 MB/s, or 6.912 TB/day | 160 MB/s peak. Size for both records and bytes. |
| Bulk gateways | Assume a tested target of 50k records/s and 8 MB/s per pod. Need max(1.1M/50k, 160/8) = 22 surviving pods. | 36 pods, 12 per zone. Losing one zone leaves 24. Scale on queue age and CPU only when downstream has capacity. |
| Bulk brokers | 80 × 3 = 240 MB/s replicated payload sustained, 480 MB/s peak. Start with 96 metric and 48 log partitions. | 12 brokers × 1 TB. Test at least 60 MB/s per surviving broker plus reads, protocol overhead, skew and repair. |
| Bulk retention | 2 h × 80 MB/s × 3 = 1.728 TB physical before overhead. | Limit outstanding unconsumed bytes to 400 GB logical, separately from physical disk checks. Stop at 360 GB outstanding or 90% physical, whichever comes first. |
| Critical ingress | Up to 1,000 compact inputs/s × 1 KB = 1 MB/s, including direct events. Up to 100 transitions/s at 1 KB each. | 24 h source journals need 86.4 GB aggregate plus margin. Allocate twice each source's contracted 24 h bytes on dedicated volumes. |
| Critical brokers | 48 h × 1.1 MB/s × 3 = 570.24 GB before state, receipts and overhead. | 3 brokers × 1 TB, one per zone. Reserve separate storage for state and changelogs. Pending alerts stay in durable state until receipt. Test state restoration with 8.64 million pending transitions. |

The 400 GB model limit tracks unread bytes. Apply the same percentage triggers to that limit and physical disk independently. At normal throughput a two-hour retention horizon exceeds 400 GB of arrivals. Under prolonged throttling, unread age can still exceed retention. Count expired offsets as bulk loss. Rebalance hot partitions and cap individual keys before adding brokers. For a full day of paging failure, clearing 8.64 million transitions at 200/s with 100/s still arriving takes another day. Negotiate provider quotas and test incident grouping before promising recovery times.

### Memory is a fixed budget

For each 2 GiB bulk gateway, budget 128 MiB for 64 concurrent decodes with 2 MiB workspace each, 256 MiB for queued batches, 256 MiB for series and rollup state, 128 MiB for outbound requests and retries, and 512 MiB for runtime, TLS and other overhead. Total 1,280 MiB leaves 768 MiB headroom. These estimates require heap and RSS profiling.

Acquire byte credits before decompression, stream with a decoded-size cap, and reject when credits run out. Bound workers, timers, map entries and socket buffers. Charge retries against the original budget. At 85% RSS refuse new bulk work and drain. Keep liveness checks independent of downstream health. Apply equivalent bounds to writers and rule processors, with critical consumers pausing and replaying from disk instead of discarding. No unlimited retry queues or per-request metric labels.

## Reproduce the outage

Run `python3 model.py` from the repo root using Python 3. No packages required. The [model](model.py) tracks FIFO age, unread bytes, service rate and policy changes each second. It checks byte conservation and the admission ceiling. Assume post-policy rates of 80, 40, 16 and 8 MB/s from Green through Emergency. These are example workload mixes, not guaranteed sampling ratios. The model omits retention expiry, physical segments, memory, network delays and P0 delivery.

| Scenario | Peak unread | Drain after recovery | Interpretation |
| --- | ---: | ---: | --- |
| Storage down 30 min, then 120 MB/s | 15.48 GB | 139 s | 15 s × 80 + 1,785 s × 8 = 15,480 MB. Net drain is 112 MB/s. |
| Same outage with 2× arrivals for first minute | 16.68 GB | 149 s | Emergency still caps admission at 8 MB/s after second 15. |
| Recovery at only 8 MB/s | 15.48 GB | Never at this rate | All capacity goes to current P1. Add writers only if the sink has spare capacity, otherwise expand the sink or tighten admission. |
| Outage lasting 48,000 s, expiry disabled in model | 360 GB | No recovery simulated | Synthetic bound check. Real expiry can remove history earlier. |

Without protection the baseline outage would accumulate 144 GB. During the outage 128.52 GB of raw traffic is omitted or reduced. Gradual recovery costs another 31.056 GB, for **159.576 GB** reduced over the complete run. The policy returns to Green at second 2,298, well after the queue empties. This is the explicit cost of avoiding a second overload.

## Acceptance tests

These are proposed staging tests. See [verification](VERIFICATION.md) for completed offline tests. Use an independent event ledger and a recording pager endpoint. Compare unique transition IDs and occurrence times, including duplicate attempts, after replay.

| Fault injection | Pass condition |
| --- | --- |
| Sustain target load for 1 h, then double for 60 s with a zone offline | Surviving gateways handle the input envelope, no OOM kills, P0 p99 under 30 s. Measure per-shard skew and RSS. |
| Block both stores for 30 min. Inject a checkout violation and direct fatal events. | Emergency within 20 s, all expected critical IDs received, no false resolves, reduced bulk volume accounted for. |
| Send millions of distinct request IDs from one tenant | Fixed map bounds hold, offending tenant records rejections, control tenant retains its allocation. |
| Stop two critical brokers, then restore quorum | No premature source ACK. Replay produces all expected transitions once deduplicated. Verify late windows and missing-source incidents. |
| Disable both pagers for 24 h and crash a dispatcher after provider acceptance | Pending state survives restart. No missing IDs after drain. Duplicate attempts grouped by incident. |
| Kill the controller and throttle a single log writer | Lease expires into Red, local limits still work, metric writers stay independent. |
| Drop a synthetic heartbeat and break dashboard access | External watchdog escalates after two missed receipts using its independent route. |

Roll out in shadow mode, compare rule results against unsampled fixtures, then enable one tenant at a time. Watch journal time remaining, replication health, oldest pending page, end-to-end canary delay, queue age, rejected bytes by reason and resident memory. Escalate when a critical journal has under six hours left. Restore quorum or expand disk before exhaustion. At exhaustion block critical appends and raise an explicit source error. Never acknowledge a record that was not saved.

Rollback pins the last signed rule and policy versions while retaining hard resource limits. Drain old rule versions through a recorded offset boundary before switching ownership. A rule change must not turn a replay into a new incident.

## Why these choices?

- **Database queries for P0** would make detection unavailable precisely when writes stall. Streaming rules cost more to operate and require careful replay semantics.
- **One large queue** would buy time but leave all traffic fighting for the same disk. Physical separation keeps the P0 guarantee measurable.
- **Sampling everything uniformly** could erase the only evidence of a critical failure. Explicit source rules require maintenance but make the protected set auditable.

### Technical references

- [Apache Kafka topic configuration](https://kafka.apache.org/41/configuration/topic-configs/) covers minimum in-sync replicas, retention and leader election.
- [OTLP specification](https://opentelemetry.io/docs/specs/otlp/) defines partial success and retry behavior.
- [Prometheus naming practices](https://prometheus.io/docs/practices/naming/) explains the series cost of unbounded label values.

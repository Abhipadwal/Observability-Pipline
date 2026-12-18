# Observability under backpressure

**DevOps & Infrastructure Design Challenge 3 · Abhijeet Padwal**


[System design](ARCHITECTURE.md) · [Docker walkthrough](poc/README.md) · [Verification](VERIFICATION.md)
If checkout starts failing while both telemetry databases are down, how does the on-call engineer find out?

The source sends critical events and payment counts to a dedicated Kafka cluster. Kafka Streams evaluates the counts without querying a database. Meanwhile, a separate ingestion path reduces the volume of metrics and logs until storage recovers.

**Design target** — 500,000 metric samples/s plus an assumed 50,000 logs/s. The repository includes a single-host Docker proof of concept and a reproducible capacity model. Production throughput and paging latency require a load test.

## How the lab works

```mermaid
flowchart TD
  subgraph critical["P0 alerts"]
    S["Critical source and SQLite journal"] --> K["Critical Kafka"]
    K --> R["Kafka Streams rules"]
    R --> T["Notification topic"]
    T --> D["Dispatcher and SQLite ledger"]
    D --> A["Alertmanager"]
    A --> P["Local webhook receipt"]
  end
  subgraph bulk["Bulk telemetry"]
    B["Metrics and logs"] --> C["OpenTelemetry Collector"]
    C --> G["Ingestion gateway"]
    G --> Q["Bulk Kafka"]
    Q --> M["Metrics writer"] --> X["Mimir"]
    Q --> L["Log writer"] --> Y["Loki"]
    M -. Feedback .-> H["Pressure controller"]
    L -. Feedback .-> H
    X -. Readiness .-> H
    Y -. Readiness .-> H
    H --> G
  end
```

| Priority | Example | Behaviour during storage failure |
| --- | --- | --- |
| P0 | Gateway failure or payment error rate above 5% | Continue evaluating and dispatching through the critical network |
| P1 | Packet loss, response time, error logs | Limit to 32 KiB/s per route in Emergency, subject to hard stops |
| P2 | CPU and memory gauges | Aggregate over 10 or 60 seconds, then drop in Emergency |
| P3 | Debug messages | Keep about 10% in Amber and drop from Red onward |

The critical path has its own broker, processes and volume. Both paths still share the host. A local receipt confirms delivery to the demo webhook only.

## Review in five minutes

1. Read the [design contract and sizing assumptions](ARCHITECTURE.md#service-contract).
2. Run the two commands below from the repository root. They require Python 3.10+ and make no service connections.
3. Inspect the [admission policy](poc/pressure/control.py), [gateway](poc/pressure/gateway.py), [checkout rule](poc/streams/src/main/java/Checkout.java) and [delivery ledger](poc/alerts/notify.py).
4. For live evidence, follow the [Docker walkthrough](poc/README.md). It includes a baseline, a two-store outage, receipt checks and recovery.

```bash
python3 model.py
python3 poc/generator/generator.py --scenario failure --start 0 --length 60 --seconds 120
```

## What the checks show

| Evidence | Result | Scope |
| --- | --- | --- |
| [Outage model](model.py) | 15.48 GB peak unread versus 144 GB without reduction, 139 s to drain | 30-minute outage, assumed rates, decimal GB |
| [Rule replay](poc/checks/test_path.py) | Gateway firing, failure-rate firing, failure-rate resolved | Kafka test driver, SQLite and simulated webhook |
| [Verification report](VERIFICATION.md) | Python suites, Java rules and configuration checks passed | Offline checks with reproduction steps |
| [Production acceptance plan](ARCHITECTURE.md#acceptance-tests) | Requires staging infrastructure | Sustained throughput, failover, p99 latency and memory safety |

## Repository guide

| Path | Responsibility |
| --- | --- |
| [Compose](poc/compose.yaml) and [topics](poc/kafka/topics.sh) | 13 long-running services, two finite generators and five application topics |
| [Generator](poc/generator/) and [Collector](poc/otel/) | Synthetic scenarios, OTLP filtering and batching |
| [Pressure control](poc/pressure/) and [consumers](poc/consumers/) | Admission, rollups, delivery, offset management and feedback |
| [Mimir](poc/mimir/) and [Loki](poc/loki/) | Storage settings and live query probes |
| [Streams](poc/streams/) and [alerts](poc/alerts/) | Window evaluation, notification retries and receipts |
| [Checks](poc/checks/) | Cross-component tests and offline setup |

**Operational limits.** Long storage outages can exhaust writer restarts. Kafka retention, local disk and the SQLite ledgers are finite. The lab uses a single replica per broker and a trusted demo source. Keep it local. The [production design](ARCHITECTURE.md) covers replication, tenant isolation and independent monitoring.

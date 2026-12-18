# Local deployment and outage demonstration

[Overview](../README.md) · [Architecture](../ARCHITECTURE.md) · [Offline checks](checks/README.md)

Use a disposable local Docker Desktop or Linux Docker environment with Compose v2, Git, curl, a POSIX shell and Python 3.10+. Start with 4 CPUs and 8 GB assigned to Docker if available. The project publishes ports 4317, 4318, 9009, 3100 and 8090 on loopback. Use synthetic data only. These instructions stop both local stores during the outage test.

## 1. Prepare the project

```bash
git clone https://github.com/Abhipadwal/Observability-Pipline.git
cd Observability-Pipline/poc
docker compose --profile '*' config --quiet
docker compose --profile '*' pull --ignore-buildable
docker compose --profile '*' build
```

For an existing checkout, enter `poc`. Run every remaining command there. On a restart with unchanged images, begin at step 2. Stop if a command fails.

## 2. Start the brokers and stores

```bash
docker compose up -d --wait --wait-timeout 240 kafka-bulk kafka-critical
sh kafka/topics.sh create
sh kafka/topics.sh check
docker compose up -d mimir loki
```

Expect five verified topics. Creation preserves existing topics. The script checks partition count, replication factor, retention and leader availability. It disables interactive stdin so Docker cannot consume the remaining topic definitions.

| Broker | Topic | Partitions | Retention |
| --- | --- | ---: | ---: |
| kafka-bulk | metrics | 6 | 2 h |
| kafka-bulk | application-logs | 3 | 2 h |
| kafka-critical | critical-events | 3 | 48 h |
| kafka-critical | critical-inputs | 3 | 48 h |
| kafka-critical | alert-notifications | 1 | 48 h |

Run these probes until both succeed. HTTP 503 can occur during startup. If it persists, inspect `docker compose logs --tail=60 mimir loki` before continuing.

```bash
python3 mimir/check.py --live
python3 loki/check_loki.py --live
```

## 3. Start processing

```bash
docker compose --profile consume --profile alerts up -d
docker compose --profile '*' ps -a
docker compose logs --tail=6 backpressure-controller
curl -fsS http://127.0.0.1:8090/receipts | python3 -m json.tool
```

Expect 13 running services. Only Kafka has Compose health checks. Wait for fresh `Green` policies on both routes with `ready=true` and `stale=false`. Check that the receipt ledger has zero pending events. Previously delivered IDs can remain visible.

Follow each monitor in a separate terminal in `poc`. Ctrl+C stops the monitor.

```bash
docker compose logs -f --tail=6 backpressure-controller ingestion-gateway
```

```bash
docker stats
```

## 4. Establish a baseline

```bash
SCENARIO=normal METRICS=100 LOGS=10 RUN_SECONDS=60 \
docker compose --profile generate up -d --no-deps --force-recreate telemetry-generator critical-generator
docker compose --profile generate logs -f telemetry-generator critical-generator
```

Wait for both finite jobs to exit successfully. Run the following checks promptly.

```bash
docker compose --profile '*' ps -a
python3 mimir/check.py --live --require-data
python3 loki/check_loki.py --live --require-data
docker compose --profile consume logs --tail=8 metrics-consumer logs-consumer
```

The target is 6,000 samples and 600 lines. The probes establish recent data availability. Check writer timestamps and statuses for fresh traffic, especially on reused volumes. The probes cannot establish exact counts or zero loss.

## 5. Stop storage and trigger a checkout incident

Save prior receipts and stop the two bulk stores. Leave both brokers running.

```bash
curl -fsS http://127.0.0.1:8090/receipts > /tmp/checkout-before.json
docker compose stop mimir loki
docker compose ps -a mimir loki
docker compose logs -f --tail=6 backpressure-controller
```

Expect Red on failed readiness and Emergency after at least 15 seconds of continuous unavailability, evaluated every 5 seconds. Press Ctrl+C once both routes show Emergency. Start the following two-minute scenario while the stores remain stopped.

```bash
SCENARIO=failure BURST_START=0 BURST_LENGTH=60 RUN_SECONDS=120 METRICS=100 LOGS=10 \
docker compose --profile generate up -d --no-deps --force-recreate telemetry-generator critical-generator
docker compose --profile generate logs -f critical-generator
```

The first minute contains 480 failures in 6,000 attempts. The second minute has a 1% failure rate. The six-bucket rolling rate falls to 4.5% after three healthy buckets. Two further healthy evaluations resolve the incident. Expect the following logical times, with additional processing and delivery delay.

| Elapsed | Evidence |
| --- | --- |
| At onset | Direct gateway firing |
| About 60 s | Failure-rate firing after a complete minute above 5% |
| About 110 s | Failure-rate resolved after three qualifying healthy evaluations |

Inspect gateway reduction and verify that both stores are still down when the new receipts arrive.

```bash
docker compose logs --tail=15 ingestion-gateway
docker compose ps -a mimir loki
curl -fsS http://127.0.0.1:8090/receipts > /tmp/checkout-after.json
python3 - <<'PY'
import json
from pathlib import Path
def read(which):
    return json.loads(Path("/tmp/checkout-" + which + ".json").read_text())
before = {r["id"] for r in read("before")["latest"]}
after = read("after")
fresh = {r["id"] for r in after["latest"] if r["id"] not in before and r["receipt"] is not None}
print("New delivered IDs", sorted(fresh), "Pending", after["pending"])
suffixes = ["-event-0-gateway-firing", "-count-50-failure-rate-firing", "-count-100-failure-rate-resolved"]
runs = {key.split("-")[0] for key in fresh}
matches = [run for run in runs if all(run + suffix in fresh for suffix in suffixes)]
if len(matches) != 1 or after["pending"]:
    raise SystemExit("Check the run ID, dispatcher and pager. Repeat the after snapshot if delivery is pending.")
print("Three expected receipts for", matches[0])
PY
```

Compare the printed run ID with the critical generator's Kafka acknowledgements. The endpoint lists 20 recent records. Run one scenario at a time. A receipt shows local webhook delivery, not human acknowledgement. If the check fails, inspect `docker compose --profile alerts logs --tail=60 alert-processor dispatcher alertmanager local-pager`. Restore the stores even if the test fails.

## 6. Recover and recheck

```bash
docker compose start mimir loki
python3 mimir/check.py --live
python3 loki/check_loki.py --live
docker compose --profile consume ps -a
```

Repeat both probes until ready. If writers have exhausted their restart budget, record that manual intervention was necessary and run the next command.

```bash
docker compose --profile consume up -d metrics-consumer logs-consumer
```

```bash
docker compose logs --tail=10 backpressure-controller
docker stats --no-stream
docker inspect --format '{{.Name}} OOMKilled={{.State.OOMKilled}} Restarts={{.RestartCount}}' $(docker compose --profile '*' ps -aq)
```

Each decrease in severity requires 120 continuous healthy seconds. Allow at least six minutes from Emergency plus backlog recovery. Repeat step 4 when both routes return to Green. Record any restarts and inspect host events for OOM kills throughout the run. A final snapshot alone cannot prove uninterrupted operation.

## 7. Stop the lab

```bash
docker compose --profile '*' stop
```

Named volumes preserve topics, queues, storage and receipts. Avoid `down -v` when retaining evidence. See [traffic scenarios](generator/README.md) for separate spike and cardinality tests.

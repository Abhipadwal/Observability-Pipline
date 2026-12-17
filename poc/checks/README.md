# Steps 7–9 · Implementation and offline tests

This is a local proof of concept. The root design describes the larger system. No workload is deployed by running the tests below.

## 7 · Reduce bulk traffic

[Control loop](../pressure/control.py) · [Gateway](../pressure/gateway.py) · [Collector](../otel/otel-config.yaml)

The Collector posts OTLP JSON to the gateway. There is no parallel Kafka exporter that can bypass admission. Every five seconds the controller checks Mimir and Loki readiness independently, reads writer snapshots and publishes two policies using atomic file replacement. The shared volume is local to this Compose project.

| Mode | P1 packet loss, response time and error logs | P2 other gauges | P3 debug logs |
| --- | --- | --- | --- |
| Green | Forward | Raw | Forward |
| Amber | Forward | 10 s rollups | About 10% by stable hash |
| Red | Forward | 60 s rollups | Drop |
| Emergency | 32 KiB/s per route in serialized item bytes | Drop | Drop |

- Disk thresholds are 60%, 75% and 85%. The signal is filesystem use on the shared feedback volume, a proxy for local disk pressure. It does not measure a remote Kafka volume.
- Writer age thresholds are 30, 120 and 300 seconds, based on the Kafka timestamp of the record being processed. This is a lag estimate. Rejections of at least 1% or 5% over the last 30 seconds trigger Amber or Red. The writer counts at most 2,000 recent attempts.
- Failed readiness forces at least Red. After 15 seconds of sustained unavailability the controller selects Emergency. A missing policy or writer heartbeat forces at least Red after the 15-second lease. The gateway also checks its own resident memory. At 85% RSS or 90% filesystem use it refuses new bulk traffic with HTTP 503.
- Each reduction in severity requires 120 healthy seconds. A recovering route remains restricted while backlog drains. Workers that exhaust their retry and Compose restart budgets may need restarting.
- Each of at most 1,000 in-memory gauge windows keeps min, max, sum, count and last. The writer stores these under distinct names such as host_cpu_utilization_percent_rollup_10s_max. Different resolutions must be queried separately. Tiny windows can expand data volume. Pending rollups can be lost on restart or Kafka failure. The PoC does not reconcile late windows.
- The P0 route is physically on the same laptop but uses separate processes, network and Kafka volume. It bypasses the Collector and this policy.

## 8 · Evaluate the critical stream

[Java topology](../streams/src/main/java/Checkout.java) · [Topology checks](../streams/src/test/java/RuleChecks.java)

The checkout source writes critical-events and critical-inputs. Both topics use the checkout-demo/lab key. Kafka Streams keeps a persistent state store with a Kafka changelog and uses exactly_once_v2 for Kafka read, state and output operations. The dispatcher reads committed records only.

1. The direct gateway event fires immediately. The generator emits one per simulated incident.
2. Six consecutive 10-second summaries form one logical minute. Divide total failures by total attempts. Require at least 100 attempts and strictly more than 5%. Repeated unhealthy evaluations do not page again.
3. Three healthy full windows emit a recovery. A gap or incomplete final bucket emits a coverage event and resets the window. Older sequences are ignored. State is per generator run. A new run needs a new full minute.
4. Each transition has a stable ID on alert-notifications. Malformed input stops processing for investigation. The small lab retains per-run keys. It has no timeout for a completely silent source, state expiration or late-window recomputation.

## 9 · Deliver and record a local receipt

[Dispatcher and receiver](../alerts/notify.py) · [Alertmanager routes](../alerts/alertmanager.yml)

The dispatcher persists each Kafka event to a shared SQLite database before committing its offset. It submits a time-limited notification to Alertmanager v2. Each transition has a distinct event_id. A resolution is its own notification, with transition=resolved. Automatic Alertmanager expiry notices are suppressed. Direct and coverage events are one-shot notifications.

An HTTP acceptance is not a delivery receipt. Only the local webhook can mark delivery. Retries reuse the same ID. Failed submissions back off to 30 seconds. Accepted submissions without receipts refresh every 30 seconds. The dispatcher preserves order per application and rule. The ledger retains receipts for 48 hours and caps stored entries at 10,000. At capacity intake stops, pending retries continue and Kafka retention becomes the limit. The lab assumes a single dispatcher and receiver on one Docker host.

Only the local webhook is configured. No email, SMS or third-party pager is contacted. After a future deployment GET http://127.0.0.1:8090/receipts shows pending count and the latest 20 IDs with Unix receipt times.

## Reproduce the checks without starting services

Use Python 3.12, JDK 21 and Maven. Run from poc. Dependencies may need downloading on first use.

```bash
python3 -m venv /tmp/telemetry-check
/tmp/telemetry-check/bin/python -m pip install -r consumers/requirements.txt opentelemetry-proto==1.38.0
mvn -f streams/pom.xml -B test-compile dependency:copy-dependencies
export REPLAY_CP="streams/target/classes:streams/target/test-classes:streams/target/dependency/*"
java -cp "$REPLAY_CP" RuleChecks
for folder in generator consumers mimir loki checks; do
  /tmp/telemetry-check/bin/python -B -m unittest discover -s "$folder" || exit 1
done
docker compose --profile '*' config --quiet
```

The offline replay sends 120 simulated seconds through the Step 3 generator and Kafka's TopologyTestDriver. It uses the real SQLite outbox and simulated Alertmanager callbacks. Expect gateway firing, failure-rate firing and failure-rate resolution. Omitting REPLAY_CP skips this Java bridge test.

For future integration the Compose profiles are consume, alerts and generate. Create topics first, start the consumers and alerts profile with the controller and Collector, wait for Green, then run the generator with SCENARIO=failure, BURST_START=0, BURST_LENGTH=60 and RUN_SECONDS=120. The default 20-second event within one minute produces only 3.33% overall. Profile startup, container networking and actual delivery still require Step 11.

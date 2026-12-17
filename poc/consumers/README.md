# Step 6 · Kafka consumers

Two independent services share one Python implementation. Both read only the bulk network. The consume profile is off by default.

| Topic | Worker | Output |
| --- | --- | --- |
| metrics | metrics-consumer | Sample-only Prometheus Remote Write v1 with raw Snappy compression to Mimir /api/v1/push |
| application-logs | logs-consumer | JSON streams to Loki /loki/api/v1/push |

## Offline verification

From poc with Python 3.12, use a virtual environment. These commands run tests without opening service connections.

```bash
python3 -m venv /tmp/telemetry-writer-env
/tmp/telemetry-writer-env/bin/python -m pip install -r consumers/requirements.txt
/tmp/telemetry-writer-env/bin/python -m unittest discover -s consumers -v
docker compose --profile generate --profile consume config --quiet
```

The tests use Step 3 payloads and simulated acknowledgements. They decode the compressed protobuf, inspect Loki JSON, and exercise retries and offset handling. The generated write_pb2.py matches write.proto and is already included.

## Delivery rules

- The metrics worker accepts the six lab gauges, converts nanoseconds to milliseconds, and restricts series to the demo service and server names. The log worker retains nanosecond strings and indexes only service_name, region and level.
- The Collector keys each signal by resource and uses one exporter worker per signal to reduce reordering. The single demo resource can concentrate traffic in one partition. This is a local ordering trade-off.
- Each worker processes one Kafka message at a time. Only acknowledged writes or durable quarantine allow a synchronous offset commit. A crash between write and commit can duplicate data.
- Rate limits, transport errors and server failures get four total attempts with jitter. Exhaustion stops the worker without advancing the offset. Compose allows five failure restarts. After a sustained outage, inspect worker status and restart stopped workers once the destination recovers. Kafka retention still applies.
- HTTP 413 triggers at most two levels of splitting. Invalid messages and terminal 400, 413 or 422 responses preserve the whole original Kafka message in the worker's SQLite rejects table. One invalid point can quarantine the batch. Check for partially accepted samples before any replay. At 100 distinct rejected messages, further quarantines fail closed.
- Each HTTP attempt emits JSON with the route, status, latency, item count and attempt number. Status 0 means transport failure. Step 7 will use these signals alongside Kafka lag.

## Later integration only

Create the five topics as described in Step 1 and wait for Mimir, Loki and the Collector to be ready. Start the two consumers before starting fresh generator traffic. Run the existing data probes while generation is active.

```bash
docker compose --profile consume up -d --build metrics-consumer logs-consumer
docker compose --profile generate up -d --build telemetry-generator critical-generator
python3 mimir/check.py --live --require-data
python3 loki/check_loki.py --live --require-data
```

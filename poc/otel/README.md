# Step 2 · Collect bulk metrics and logs

[Step 1](../README.md) created the Kafka configuration. This step adds one Collector to the bulk network. The first useful check is whether a permitted measurement and a cleaned log would reach the correct topics. The sample deliberately includes a forbidden metric dimension so the filter can be tested later.

```mermaid
flowchart TD
    A["Synthetic OTLP source"] --> B["OTLP receiver"]
    B --> C["Memory limiter"]
    C --> D["Drop metrics with forbidden IDs"]
    C --> E["Clean log attributes"]
    D --> F["Batch metrics"]
    E --> G["Batch logs"]
    F --> H["Bulk Kafka · metrics"]
    G --> I["Bulk Kafka · application-logs"]
```

## Review without deploying

From the repository root, run these commands. Python 3 uses only its standard library. The Compose check needs Docker Compose v2. The last check is optional if the matching Collector binary is installed locally.

```bash
cd poc
python3 otel/sample.py
docker compose config --quiet
otelcol-contrib validate --config=otel/otel-config.yaml
```

The sample prints two HTTP payloads. Nothing is sent without the explicit send flag. Both validators should exit successfully. The configuration was checked with Compose v2.39.4 and Collector Contrib v0.140.0. Neither command starts the pipeline.

## Follow one measurement

1. A host application can send OTLP over gRPC to 127.0.0.1:4317 or HTTP to 127.0.0.1:4318. The example uses HTTP JSON. Containers on the bulk network use otel-collector as the hostname. The HTTP paths are /v1/metrics and /v1/logs.
2. Both receiver protocols have a 1 MiB request limit. The memory limiter checks every second. Above the 320 MiB soft threshold it can refuse data with a retryable error. Above 400 MiB it also forces garbage collection. The Compose limit is 512 MiB and the Go runtime target is 380 MiB. These are tuning assumptions. Bursts and allocations outside the Go heap still matter.
3. The metrics filter drops points carrying request.id or user.id at resource or data-point level. Simply deleting a dimension can make independent counters collide. Logs retain their body while the same two attribute names are removed. This is a narrow demonstration. It does not redact free text or cap all distinct series. Step 3 should use bounded dimensions such as host.name.
4. Each signal batches separately. A batch is sent at around 100 items or after 1 second. The 200-item maximum splits large batches. These are record counts, not byte limits. The Kafka producer can still reject oversized payloads.
5. The Contrib Kafka exporter uses OTLP JSON for readable lab messages. Its in-memory queue allows 20 requests per signal with two workers. Retryable failures use backoff with a 30-second elapsed budget. Full queues, process restarts and exhausted retries can lose bulk data. A successful OTLP response alone cannot prove Kafka delivery.

## Where the gateway fits

The Collector writes directly to kafka-bulk:9092 for this stage. When the custom admission gateway exists, replace the Kafka exporter with an OTLP HTTP exporter pointing to that gateway. Move Kafka production behind its admission policy. Avoid running both routes together because one would bypass shedding and duplicate data.

P0 inputs must leave the source independently before filtering. This service has no critical network access. The dedicated exporter, alert rules and paging are future components.

## Optional integration check for a later session

Only use the following commands when ready to run containers, from poc. Create the topics first because automatic creation is disabled. Use a fresh lab for the two one-message reads. Existing topics can return older records first.

```bash
docker compose up -d --wait kafka-bulk kafka-critical
sh kafka/topics.sh create
docker compose up -d otel-collector
docker compose logs --tail 30 otel-collector
python3 otel/sample.py --send
for topic in metrics application-logs; do
  docker compose exec -T kafka-bulk /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka-bulk:9092 --topic "$topic" \
    --from-beginning --max-messages 1 --timeout-ms 15000
done
docker compose down
```

| Input | Expected Kafka output |
| --- | --- |
| demo.cpu.percent with host.name=demo-1 | Value 72.5 in metrics |
| demo.rejected with request.id=REMOVE-ME | No point with that name in metrics |
| Checkout demo received with request.id=REMOVE-ME | Body remains in application-logs, the ID attribute is absent |

If either consumer times out, check broker health, verify topics with the Step 1 script, and inspect Collector logs. A container being started does not establish receiver readiness. A connection refusal immediately after startup can require waiting for the receiver to listen.

[Kafka exporter settings](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.140.0/exporter/kafkaexporter) · [Collector configuration](https://opentelemetry.io/docs/collector/configuration/)

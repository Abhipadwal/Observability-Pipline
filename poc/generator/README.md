# Step 3 · Generate checkout telemetry

Run these commands from the **poc** directory. Python 3.10+ is sufficient for preview. The default path prints data locally, uses a fixed timestamp origin and seed, and makes no service connections.

```bash
python3 generator/generator.py
python3 generator/generator.py --scenario spike --factor 3
python3 generator/generator.py --scenario cardinality
python3 generator/generator.py --scenario failure --start 0 --length 60
python3 generator/generator.py --scenario combined
```

## Interpret the output

Each simulated second normally offers 100 gauge measurements plus 10 logs. Metrics cycle through CPU, memory, bandwidth, packet loss, network latency and checkout response time. Each host has up to six distinct measurements. Increasing the rate adds simulated hosts. The gauge values are synthetic and independent of transaction counts.

| Scenario | Effect during the configured interval |
| --- | --- |
| normal | Steady traffic, 1 failed attempt per 100 |
| spike | Multiply metric and log rates. Payment volume stays constant |
| cardinality | Add a unique request.id to every fifth metric and log, starting with the first of each tick |
| failure | Increase payment failures to 8 per 100, increase error logs and emit one direct gateway failure event at onset |
| combined | Enable all three changes |

With the defaults, the interval is seconds 10 through 29 inclusive. Combined gives 40 × 100 + 20 × 200 = 8,000 points and 800 logs. Of these, 800 points and 80 logs carry request.id. The Step 2 filter should drop those points and strip that attribute from those logs. The preview counts generated records before filtering. It does not run the Collector.

The payment source emits six ten-second deltas. The failures are 10, 80, 80, 10, 10 and 10 out of 1,000 each. That is 200/6,000, or 3.33% across the full minute. A direct critical event is independent of the ratio. To exceed the future 5% rolling-minute threshold, use the full-minute failure command above. It generates 480 failures out of 6,000. A final short window is emitted when a finite run ends mid-window.

## Change the inputs

| Preview flag | Compose variable | Default |
| --- | --- | ---: |
| --metrics | METRICS | 100 |
| --logs | LOGS | 10 |
| --seconds | RUN_SECONDS | 60 |
| --start | BURST_START | 10 |
| --length | BURST_LENGTH | 20 |
| --factor | SPIKE_FACTOR | 2 |
| --scenario | SCENARIO | normal |

Example for a 10-second offline preview with 1,000 metrics and 100 logs per second:

```bash
python3 generator/generator.py --metrics 1000 --logs 100 --seconds 10
```

Preview runs for 1–3,600 simulated seconds. Live mode accepts 0 for continuous generation. The configured rates multiplied by the factor must fit 20,000 records per tick. Each HTTP request carries at most 100 records. These are target rates, and slow requests may lengthen live ticks. The two live processes use independent clocks, so compare scenarios by relative tick.

## Trace the two routes

- **Bulk** sends OTLP JSON over HTTP to otel-collector:4318 at /v1/metrics and /v1/logs. A failed request skips the rest of that tick. Collector acceptance does not confirm Kafka storage.
- **Critical** sends JSON to kafka-critical:9092. The critical-inputs topic receives attempts and failures by time window. The critical-events topic receives the direct event. Both use checkout-demo/lab as their key. A separate process and network isolate this source from bulk HTTP stalls.
- **Recovery** uses a SQLite outbox on a named volume. The producer deletes a record only after acknowledgement. A restart retries pending entries using the same IDs. The downstream processor must deduplicate by ID. At 10,000 pending rows the generator stops with an explicit error. A partial window still in progress can be lost on abrupt shutdown.

## Verify offline

```bash
docker compose --profile generate config --quiet
python3 -m unittest discover -s generator -v
```

The test suite uses a fake Kafka acknowledgement and temporary SQLite storage. The schema test is optional. To enable it in a separate virtual environment, install opentelemetry-proto==1.38.0 there. The Kafka client dependency is only needed by the live critical role.

## Optional live procedure for a later session

Use only after deciding to start services. The generator profile stays off during ordinary Compose startup. Create all five topics before generating data. Wait until the Collector reports readiness in its logs.

```bash
docker compose up -d --wait kafka-bulk kafka-critical
sh kafka/topics.sh create
docker compose up -d otel-collector
docker compose logs --tail 30 otel-collector
SCENARIO=combined docker compose --profile generate up -d --build telemetry-generator critical-generator
docker compose --profile generate logs -f telemetry-generator critical-generator
```

After the run, verify both Kafka clusters using the topic checks in Steps 1 and 2. To read the most recent count on a fresh lab, inspect the count stream below. Existing topics can contain earlier runs. Match the run ID.

```bash
docker compose exec -T kafka-critical /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-critical:9092 --topic critical-inputs --from-beginning --max-messages 6 --timeout-ms 15000
docker compose --profile generate down
```

This step produces events. Rule evaluation, dispatch and delivery receipts are later modules. No 500k/s performance claim follows from this lab.

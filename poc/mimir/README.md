# Step 4 · Store and query metrics with Grafana Mimir

**What works at this stage?** The Compose definition adds a single Mimir process with a persistent local volume. Step 3 ends at Kafka. Step 6 will add the consumer that converts Kafka messages into Prometheus Remote Write requests. A healthy, empty Mimir instance is therefore expected.

```mermaid
flowchart TD
  K["Bulk Kafka · metrics"] -.-> W["Step 6 · metrics consumer"]
  W -.-> D["Distributor · checks writes"]
  D --> I["Ingester · recent samples and write-ahead log"]
  I --> B["Local time-series blocks"]
  B --> C["Compactor · merge and expire blocks"]
  Q["PromQL query"] --> R["Query frontend and querier"]
  R --> I
  R --> S["Store gateway"]
  S --> B
```

The diagram shows logical components. Mimir runs them together using target all. The critical Kafka network stays separate. No P0 rule needs a query to this database.

## Read the configuration

Open [mimir.yaml](mimir.yaml) and the mimir service in [compose.yaml](../compose.yaml).

| Setting | Lab choice | Why it matters |
| --- | --- | --- |
| Image and mode | grafana/mimir:2.17.3, single tenant | Reproducible small lab. No tenant header is needed. Use only synthetic data. |
| Networking | bulk network, host 127.0.0.1:9009 | Other containers use mimir:9009. There is no public listener on the host network. |
| Local state | mimir-data mounted at /data | Recent time-series state and the write-ahead log live in /data/tsdb. Historical blocks use /data/objects/blocks. |
| Ring and replication | In-memory membership, one replica | A single process has no redundancy. A volume can survive a container restart but not loss of the host disk. |
| RAM | 1 GiB container limit, 768 MiB Go target | Initial lab settings. Actual memory use depends on series count, concurrent queries and ingestion. |
| Per-tenant ingestion | 2,000 samples/s, burst capacity 4,000 | The default 100/s and 2× spike fit. A sustained higher rate is useful later for testing throttling. Burst capacity is a token budget, not a second sustained rate. |
| Series limits | 10,000 per tenant, 2,000 per metric, 24 labels per series | Backstop for unexpected label growth. Rejecting new series differs from slowing all requests. |
| Block retention | 24 hours | The compactor marks old blocks for eventual deletion. This is neither an exact deletion time nor a hard disk quota. |

The 4,000 burst tokens and 10,000 series are PoC assumptions. The production design has different capacity targets. Log storage belongs to Loki in Step 5.

## Inspect without running any services

Run from the repository's poc folder. The first command prints a plan only. The six tests supply synthetic HTTP responses. Compose and Mimir commands require their respective local binaries. The Mimir modules flag validates the configuration and lists modules before exiting.

```bash
python3 mimir/check.py
python3 -m unittest discover -s mimir -v
docker compose --profile generate config --quiet
mimir -config.file=mimir/mimir.yaml -modules
```

## Hand-off to the Step 6 writer

1. Read OTLP JSON from the metrics topic. Extract each gauge point, its resource and its event timestamp. Keep an allowlist of labels. Never copy request IDs into a time series.
2. Map service.name to service_name and host.name to host_name. For example, host.cpu.utilization at 72.5 percent on server-0000 becomes the following sample. Preserve percentage units on a 0–100 scale.

```text
host_cpu_utilization_percent{service_name="checkout-demo",host_name="server-0000"} 72.5
```

3. Convert nanoseconds to integer milliseconds, sort labels by name, include __name__, preserve timestamp order per series and batch writes. Ensure consistent per-series processing across Kafka partitions. Kafka JSON itself cannot be sent directly to this endpoint.
4. POST a Snappy block-compressed Prometheus Remote Write v1 protobuf WriteRequest to **http://mimir:9009/api/v1/push**. Set Content-Type to application/x-protobuf, Content-Encoding to snappy, X-Prometheus-Remote-Write-Version to 0.1.0 and a descriptive User-Agent.
5. Commit only the contiguous Kafka offsets covered by successful writes or recorded terminal dispositions. Retry timeouts, 429 and 5xx with bounded backoff. Inspect validation errors, account for possible partial acceptance and quarantine permanently invalid samples. Avoid blindly retrying an entire invalid batch. Report rejects and write latency to Step 7.

## Optional read-only checks after a future deployment

When ready to run only the database, use the following from poc. The image is distroless, so the probe runs from the laptop rather than assuming shell tools inside the container.

```bash
docker compose up -d mimir
python3 mimir/check.py --live
```

If the service is still initialising, inspect docker compose logs --tail 60 mimir and repeat the probe after readiness. GET /ready must respond successfully. The query vector(1) exercises PromQL even if there are no stored samples. The final query looks for recent checkout CPU series. Use the stricter check only while the future Step 6 writer is sending current samples.

```bash
python3 mimir/check.py --live --require-data
```

For Grafana in Step 10 select a Prometheus data source at http://mimir:9009/prometheus. For a manual persistence test later, note a sample and its timestamp, restart Mimir, wait for readiness and query at that same timestamp. The live instant query alone cannot establish persistence. To stop just this service, run docker compose stop mimir. Avoid removing the named volume if you need its data.

[Versioned configuration reference](https://github.com/grafana/mimir/blob/mimir-2.17.3/docs/sources/mimir/configure/configuration-parameters/index.md) · [Remote Write v1](https://prometheus.io/docs/specs/prw/remote_write_spec/) · [Mimir HTTP API](https://grafana.com/docs/mimir/latest/references/http-api/)

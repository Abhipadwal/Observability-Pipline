# Step 5 · Store and query checkout logs

When payment latency rises, Mimir shows when it happened. Loki lets you look for messages such as “Payment timeout” in that interval. This step prepares the database. The Kafka consumer in Step 6 will supply log entries. An empty database is expected until then.

```mermaid
flowchart TD
  K["Bulk Kafka · application-logs"] -.-> W["Step 6 · log consumer"]
  W -.-> D["Loki distributor · validate and limit"]
  D --> I["Ingester · recent logs and WAL"]
  I --> B["Filesystem · compressed chunks and TSDB index"]
  C["Compactor · retention"] --> B
  G["Grafana or probe"] --> Q["LogQL query"]
  Q --> I
  Q --> B
```

## Inspect without deployment

From the repository's poc directory, use the following commands. Python 3 uses only its standard library. The last two checks require Docker Compose v2 and a local Loki binary respectively. The executable may be named loki-linux-amd64 or loki-darwin-arm64 on your system.

```bash
python3 loki/check_loki.py
python3 -m unittest discover -s loki -v
docker compose --profile generate config --quiet
loki -config.file=loki/loki.yaml -verify-config=true
```

The probe prints a plan unless explicitly passed --live. Eight tests exercise simulated responses, including unexpected labels, wrong timestamp units and a healthy database with no matching records. The configuration was checked offline with Loki 3.5.8 and Docker Compose 2.39.4.

## Storage and protection

See [loki.yaml](loki.yaml) and [the Compose service](../compose.yaml).

| Setting | Starting choice | Reason |
| --- | --- | --- |
| Deployment | One process, one replica, in-memory ring | Keep the laptop lab small. No host redundancy. |
| Access | Bulk network, host 127.0.0.1:3100 | The lab has no authentication. Use synthetic records only. The critical pipeline remains independent. |
| Persistence | Named volume loki-data mounted at /loki | The write-ahead log records recent writes for restart recovery. Compressed chunks hold log content. The index maps stream labels and time ranges to chunks. |
| Schema | TSDB v13 with a daily index | Supports retention and optional structured metadata. The index period is separate from data retention. |
| Retention | 24 h, then asynchronous cleanup with a 2 h deletion delay | Compaction marks expired chunks before deletion. This is not a hard disk quota. |
| Ingestion | 1 MB/s tenant rate, 2 MB burst, 512 KB/s per stream with a 1 MB burst | Byte budgets distinguish large logs from small events. A single noisy stream can throttle before the tenant limit. |
| Cardinality | 1,000 active streams, 8 labels per stream | Server-side backstops. The writer should allow only three named labels. |
| Line length | 16 KB, truncation off | Check size upstream. Account for oversized entries explicitly. |
| Memory | 768 MiB container limit, 560 MiB Go target, 128 MB WAL replay ceiling | Initial budgets. Profile under load before inferring any OOM protection. |

Loki accepts out-of-order records within half the configured maximum chunk age relative to the newest entry in that stream. Five hours allows a 2.5-hour window for the two-hour Kafka backlog and a margin. This increases potential memory pressure. Prefer ordered, oldest-first replay. Kafka expiry, clock skew and other validation limits can still cause loss.

## Step 6 writer contract

Consume OTLP JSON from application-logs, traverse resourceLogs, scopeLogs and logRecords, and send batches to POST http://loki:3100/loki/api/v1/push with Content-Type application/json. Use each record's timeUnixNano as a decimal string. The example below shows the wire format with a historical timestamp. Use current event times when testing.

```json
{
  "streams": [{
    "stream": {"service_name":"checkout-demo","region":"lab","level":"error"},
    "values": [["1700000000000000000","Payment timeout"]]
  }]
}
```

- Set service_name from the approved service.name value checkout-demo. Assign the lab region for this generator. Map severityText to debug, error or other. These choices give at most three intended streams for one service and one region.
- Each unique label combination creates a stream. Never promote request IDs, user IDs or arbitrary host names into the index. Keep approved troubleshooting details in the line or structured metadata after redaction. The Step 2 Collector already removes selected ID attributes.
- Group records by label set. Sort by event time within each batch. Commit contiguous Kafka offsets after acknowledged writes or explicitly recorded terminal outcomes. Retry timeouts, 429 and 5xx with bounded backoff and jitter. Split oversized requests. Quarantine invalid records and account for partial acceptance and possible duplicates.
- Track rejected bytes, oldest unread age and last successful write independently of the metrics path. Throttling Loki should not slow Mimir or disable critical payment detection.

## LogQL for investigation

Use the data source URL http://loki:3100 inside the bulk network. Choose the same time range as the Mimir latency spike.

| Question | Query |
| --- | --- |
| What did checkout log? | `{service_name="checkout-demo",region="lab"}` |
| Which errors mention timeouts? | `{service_name="checkout-demo",level="error"} |= "Payment timeout"` |
| How many error lines arrived in five minutes? | `sum(count_over_time({service_name="checkout-demo",level="error"}[5m]))` |

Log counts describe retained evidence. Sampling or shedding can reduce them. The P0 failure ratio must use the separate unsampled transaction counts.

## Optional later checks

Only after a future deployment, run the first command to test readiness and a five-minute range query. Use the second while Step 6 is actively writing fresh checkout logs.

```bash
python3 loki/check_loki.py --live
python3 loki/check_loki.py --live --require-data
```

The probe reads up to 50 lines. A healthy empty response passes the first check and fails the second. A connection refusal indicates no reachable listener. A readiness failure can mean startup is still in progress. If the query is empty after Step 6, inspect consumer offsets, timestamps, labels and HTTP responses before blaming storage.

[Configuration reference](https://grafana.com/docs/loki/latest/configure/) · [HTTP API](https://grafana.com/docs/loki/latest/reference/loki-http-api/) · [Retention](https://grafana.com/docs/loki/latest/operations/storage/retention/)

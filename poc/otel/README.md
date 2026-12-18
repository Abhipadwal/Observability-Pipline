# Bulk ingestion

The [Collector](otel-config.yaml) receives OTLP on 4317 (gRPC) and 4318 (HTTP). The receiver limits requests to 1 MiB. Memory limiting precedes filtering. Both pipelines batch up to 200 records and export uncompressed JSON to the [gateway](../pressure/gateway.py) on port 8080. Only the gateway writes bulk Kafka messages. The critical producer bypasses the Collector.

Metric points with `request.id` or `user.id` on their resource or point are dropped. For logs the Collector removes these attributes. Free text still requires redaction at the source. The gateway checks a service and gauge allowlist. The exporter queues 20 requests and retries for up to 30 seconds. A successful OTLP response can precede a downstream failure.

Run from `poc`. Preview is offline. Send only with the [lab](../README.md) healthy and Green.

```bash
python3 otel/sample.py
python3 otel/sample.py --send
docker compose logs --tail=12 ingestion-gateway
```

The fixture includes CPU for `server-0000`, a point with a forbidden ID and one INFO line. Expect one allowed gauge and one cleaned line. The log writer maps INFO to `other`. Use the generator for sustained traffic.

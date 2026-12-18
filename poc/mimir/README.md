# Metric storage

[Mimir configuration](mimir.yaml) runs one process with a filesystem volume, replication factor one and a 24-hour retention setting. The lab allows 2,000 samples/s with a 4,000-sample burst, 10,000 series per user and 2,000 per metric.

The [writer](../consumers/consumer.py) converts approved gauges into Snappy-compressed Prometheus Remote Write requests at `/api/v1/push`. Samples use milliseconds. Rollup names include width and statistic. Query each resolution separately.

From `poc` after [startup](../README.md), run the first probe for readiness and PromQL, then the second with recent Green traffic.

```bash
python3 mimir/check.py --live
python3 mimir/check.py --live --require-data
```

```promql
host_cpu_utilization_percent{service_name="checkout-demo"}
```

An empty instant query can mean the latest raw sample is too old or admission is reducing P2 data. Check the policy, writer HTTP statuses and `host_cpu_utilization_percent_rollup_10s_max` during Amber.

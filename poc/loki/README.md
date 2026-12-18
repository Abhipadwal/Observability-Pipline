# Log storage

[Loki configuration](loki.yaml) uses a single tenant, filesystem storage, a local write-ahead log and 24-hour retention with asynchronous deletion. The lab limits ingestion to 1 MB/s, 1,000 active streams per user and 16 KB per line.

The [writer](../consumers/consumer.py) posts JSON with nanosecond timestamps to `/loki/api/v1/push`. Its index labels are `service_name`, `region` and `level`. Request IDs would multiply the number of streams and are excluded from the label set.

From `poc` after [startup](../README.md), use the second check only with recent traffic. It looks back five minutes and returns up to 50 lines.

```bash
python3 loki/check_loki.py --live
python3 loki/check_loki.py --live --require-data
```

```logql
{service_name="checkout-demo",region="lab",level="error"} |= "Payment timeout"
```

Debug logs disappear under Red and Emergency. Check the current policy before treating an empty debug query as a storage failure.

# Verification and open risks

**18 December 2026** · [Reviewed source f317ec3](https://github.com/Abhipadwal/Observability-Pipline/tree/f317ec33004a7d135dd4b32127fcb13534f19a7d) · [Run locally](poc/README.md)

## Results from the offline review

| Check | Result | What it establishes |
| --- | --- | --- |
| Python unittest | 47 passed on the reviewed source, 48 passed with the sample regression added | Generator 8, writers 11, Mimir 6, Loki 8, cross-component checks 15 in this revision |
| Java 21 and Kafka Streams 4.1.1 | RuleChecks passed | Duplicate direct input, exact 5% boundary, firing, recovery and sequence gaps |
| 120-second replay | Three expected transitions and three simulated receipts | Rule output reached the SQLite ledger through a simulated notification callback |
| Compose v2.39.4 | All 15 services parsed | Local Dockerfile sources and file mounts resolved |
| Configuration | Collector 0.140.0, Loki 3.5.8 and Alertmanager 0.28.1 checks passed. Mimir 2.17.3 parsed the configuration with the modules flag. | Configuration checks only |
| Kafka topic script | Create and check each reached five topics against a stub | Shell control flow and expected metadata parsing |
| Capacity model | Four scenarios and built-in assertions passed | Byte accounting, recovery rate and hard backlog ceiling |

The review environment had no accessible Docker daemon. Image builds, broker connectivity, real Alertmanager delivery, sustained load, OOM behaviour and live failover remain outside these results. The [walkthrough](poc/README.md) describes how to collect local evidence. The [staging tests](ARCHITECTURE.md#acceptance-tests) address production claims.

## Reproduce

Run `python3 model.py` from the root. Follow the [offline test setup](poc/checks/README.md) with the Java classpath exported. Otherwise the Python runner skips the topology replay. The review used the Eclipse Java compiler with Java 21 and manually resolved jars. The documented Maven route builds the same test sources. The offline classpath emitted an SLF4J warning about a missing logging implementation. Verify Kafka Streams diagnostics before operational use.

With matching validation tools on PATH, run from `poc`.

```bash
docker compose --profile '*' config --quiet
sh -n kafka/topics.sh
sh kafka/topics.sh plan
otelcol-contrib validate --config=otel/otel-config.yaml
loki -config.file=loki/loki.yaml -verify-config
amtool check-config alerts/alertmanager.yml
mimir -config.file=mimir/mimir.yaml -modules
```

In the replay, the first full window had 480 failures in 6,000 attempts. The third healthy evaluation had 130 in 6,000. The direct event fired independently. The walkthrough's receipt checker also accepted these three IDs using a simulated response. Compare the run prefix with the producer logs in a live test.

## Review findings

| Finding | Disposition |
| --- | --- |
| The old Collector guide bypassed the gateway. Several guides described existing modules as future work. | Updated the topology, component guides and startup order. |
| The example used an unsupported gauge and host. | Changed the positive fixture to `host.cpu.utilization` and `server-0000`. Retained the forbidden point and added a regression test. |
| The checks guide omitted PyYAML. | Included `checks/requirements.txt` in the install command. |
| The topic loop previously stopped at one topic. | The reviewed branch already disables interactive stdin. Verify all five against live brokers. |
| Finder metadata was tracked. | Removed the tracked file and added ignore rules. |

## Open risks before production

1. **A prolonged outage can stop a writer.** Four attempts per delivery and five configured failure restarts can expire. Keep offsets uncommitted, pause affected partitions and maintain polling with bounded retries in production. Measure oldest unconsumed age against retention.
2. **P0 durability depends on the host.** The lab uses replication factor one, a local journal and a 10,000-row delivery ledger. A full journal stops the source. A full ledger pauses intake and Kafka retention continues. Partial source windows can disappear on shutdown. Use replicated storage and an independent watchdog.
3. **Coverage needs an arriving record.** A sequence gap emits a coverage event when a later bucket arrives. Complete source silence is invisible. Per-run rule state has no expiry. Malformed critical records can halt evaluation. Monitor progress externally and define a replay procedure.
4. **Capacity is deliberately small.** The single HTTP worker and constant Kafka key constrain throughput. Mimir is configured for 2,000 samples/s. The controller reads record age and shared filesystem usage as proxies. Broker and alerting processes share host resources and some lack explicit container memory limits.
5. **Bulk delivery is lossy under pressure.** Aggregation windows live in memory. A restart or failed flush can lose them. Gateway forwarded counts exclude later rollup output. Retried writes can duplicate samples. Track accepted, rolled up, rejected and expired data separately before claiming a measured reduction.
6. **Alert receipts have a narrow meaning.** SQLite deduplicates IDs within retention. A webhook receipt does not establish external provider reliability or human acknowledgement. Measure end-to-end latency independently.

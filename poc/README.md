# Step 1 · Separate Kafka clusters

An outage in historical storage must leave an independent path for checkout alerts. This first module defines the two message buffers. Later modules will add the telemetry source, collector, controller, consumers and alert delivery.

## Inspect without deploying

From the repository root on macOS, run these commands in Terminal. The first two need only the shell. The third requires Docker Compose v2. None starts a container.

```bash
cd poc
sh -n kafka/topics.sh
sh kafka/topics.sh plan
docker compose config --quiet
```

The plan prints five rows. A successful configuration check is silent. If Docker is missing, you can still read the plan. Open compose.yaml and follow the two services below the shared settings.

| Internal address | Topic | Partitions | Retention | Intended contents |
| --- | --- | ---: | ---: | --- |
| kafka-bulk:9092 | metrics | 6 | 2 h | Accepted measurements and rollups |
| kafka-bulk:9092 | application-logs | 3 | 2 h | Sampled and filtered logs |
| kafka-critical:9092 | critical-inputs | 3 | 48 h | Unsampled counts that drive P0 rules |
| kafka-critical:9092 | critical-events | 3 | 48 h | Direct critical events |
| kafka-critical:9092 | alert-notifications | 1 | 48 h | Alert transitions ready for dispatch |

For example, 80 failures out of 1,000 attempts go to critical-inputs. A later rule processor will calculate 8% and publish a firing transition to alert-notifications. A debug log about a single request belongs in application-logs. Dropping that log cannot change the 8% calculation.

## Why each setting exists

- Each single-node cluster runs both Kafka roles. The broker handles records. The KRaft controller manages cluster metadata. Node 1 belongs to a different cluster in each service.
- Each service advertises its Compose DNS name on 9092. Port 9093 handles controller traffic. No Kafka ports are published to the laptop. Run CLI tools inside the containers.
- Different cluster IDs, network names and data volumes separate the two message paths. Never change a cluster ID while reusing a formatted data volume.
- One replica is the only viable setting per single-broker cluster. The two brokers do not replicate one another. A host failure can take down both paths. Retention is time based and cannot prevent disk exhaustion.
- Disabling automatic topic creation catches misspelled names. The setup script creates topics explicitly. Any later Kafka Streams app must also be able to create its own internal topics.
- These partition counts are small lab defaults. They do not establish a throughput limit. Keep this plaintext setup local and use synthetic inputs only.

## Optional runtime check for later

Run from poc only when you want containers. The first command pulls the image if needed. Wait for both health checks to pass.

```bash
docker compose up -d --wait kafka-bulk kafka-critical
docker compose ps
sh kafka/topics.sh create
sh kafka/topics.sh check
```

Create preserves existing topics and checks their settings. Check only reads metadata. Expect five Verified lines. If one is missing, inspect that broker before proceeding.

```bash
docker compose logs --tail 80 kafka-bulk kafka-critical
docker compose exec -T kafka-critical /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-critical:9092 --describe
```

To demonstrate separation later, stop the bulk broker and list topics on the critical broker. The three critical topics should remain available. Restart the bulk broker afterwards.

```bash
docker compose stop kafka-bulk
docker compose exec -T kafka-critical /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-critical:9092 --list
docker compose up -d --wait kafka-bulk
docker compose down
```

The last command stops the lab and preserves named volumes. This exercise tests broker independence. End-to-end P0 delivery requires later modules.

[Apache Kafka Docker examples](https://github.com/apache/kafka/tree/4.1.1/docker/examples) · [Compose configuration reference](https://docs.docker.com/reference/cli/docker/compose/config/)

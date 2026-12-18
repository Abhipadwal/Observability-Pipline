#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
mode=${1:-plan}
case "$mode" in plan|create|check) ;; *) echo 'Use plan, create or check' >&2; exit 2;; esac
kafka() {
  docker compose exec -T --interactive=false "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$broker:9092" "$@"
}
while read -r broker topic partitions retention; do
  printf '%s  %s  partitions=%s  retention.ms=%s\n' "$broker" "$topic" "$partitions" "$retention"
  if [ "$mode" = plan ]; then continue; fi
  if [ "$mode" = create ]; then
    kafka --create --if-not-exists --topic "$topic" --partitions "$partitions" --replication-factor 1 --config "retention.ms=$retention"
  fi
  info=$(kafka --describe --topic "$topic")
  printf '%s\n' "$info" | grep -Eq "PartitionCount:[[:space:]]*$partitions([[:space:]]|$)" || exit 1
  printf '%s\n' "$info" | grep -Eq 'ReplicationFactor:[[:space:]]*1([[:space:]]|$)' || exit 1
  printf '%s\n' "$info" | grep -Eq "retention.ms=$retention([,[:space:]]|$)" || exit 1
  printf '%s\n' "$info" | grep -Eq 'Leader:[[:space:]]*-1' && exit 1
  echo "Verified $topic"
done <<'TOPICS'
kafka-bulk metrics 6 7200000
kafka-bulk application-logs 3 7200000
kafka-critical critical-events 3 172800000
kafka-critical critical-inputs 3 172800000
kafka-critical alert-notifications 1 172800000
TOPICS

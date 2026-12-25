set -euo pipefail

for topic in events events.dlt; do
    /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka-1:9092 \
        --create --if-not-exists --topic "$topic" \
        --partitions 3 --replication-factor 3 \
        --config min.insync.replicas=2

    description=$(/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic "$topic")
    printf '%s\n' "$description"

    if ! grep -Eq 'PartitionCount: 3.*ReplicationFactor: 3.*min.insync.replicas=2' <<< "$description"; then
        printf 'Unexpected topic configuration: %s\n' "$topic" >&2
        exit 1
    fi
done

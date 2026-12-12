#!/usr/bin/env bash
set -euo pipefail

fsck_report() {
    docker compose exec -T namenode hdfs fsck /datasets/events.csv -files -blocks -locations
}

wait_for_state() {
    local expected="$1"
    local report
    local attempt

    for attempt in {1..60}; do
        report="$(fsck_report 2>&1)"

        if grep -Eq "${expected}" <<< "${report}"; then
            printf '%s\n' "${report}"
            return 0
        fi

        sleep 3
    done

    printf 'Timed out waiting for fsck state: %s\n%s\n' "${expected}" "${report}" >&2
    return 1
}

restore_datanode() {
    docker compose start datanode-3
}

printf 'Hypothesis is recorded in README.MD before the experiment.\n'
printf '\n=== Before stop ===\n'

docker compose exec -T namenode bash -c '
    set -euo pipefail

    hdfs fsck /datasets/events.csv -files -blocks -locations | tee /artifacts/hadoop/fsck-before.txt
'

trap restore_datanode EXIT
docker compose stop datanode-3

printf '\n=== DataNode stopped ===\n'

wait_for_state 'Under-replicated blocks:[[:space:]]+[1-9]' \
    | docker compose exec -T namenode tee /artifacts/hadoop/fsck-degraded.txt

docker compose exec -T namenode bash -c '
    set -euo pipefail

    hdfs dfs -cat /datasets/events.csv | cmp - /artifacts/hadoop/events.csv
    printf "PASS: complete HDFS file is readable and unchanged\n"
' | docker compose exec -T namenode tee /artifacts/hadoop/degraded-read.txt

docker compose exec -T namenode /opt/hw/job.sh with-combiner degraded

restore_datanode
trap - EXIT

printf '\n=== DataNode restored ===\n'

wait_for_state 'Under-replicated blocks:[[:space:]]+0' \
    | docker compose exec -T namenode tee /artifacts/hadoop/fsck-restored.txt

printf '\nPASS: reading, MapReduce and replication recovery verified.\n'

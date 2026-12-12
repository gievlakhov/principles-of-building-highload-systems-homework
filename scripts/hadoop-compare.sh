#!/usr/bin/env bash
set -euo pipefail

docker compose exec -T namenode /opt/hw/job.sh without-combiner
docker compose exec -T namenode /opt/hw/job.sh with-combiner

docker compose exec -T namenode bash -c '
    set -euo pipefail

    diff /artifacts/hadoop/without-combiner/result.tsv /artifacts/hadoop/with-combiner/result.tsv

    for mode in without-combiner with-combiner; do
        printf "\n=== %s ===\n" "${mode}"
        cat "/artifacts/hadoop/${mode}/counters.txt"
    done
'

#!/usr/bin/env bash
set -euo pipefail

docker compose up --build -d
docker compose wait hadoop-init
docker compose up -d --wait --wait-timeout 600 clickhouse redis

bash scripts/hadoop-compare.sh
bash scripts/hadoop-failure.sh
bash scripts/clickhouse-queries.sh
bash scripts/redis-demo.sh

printf '\nPASS: all three parts verified.\n'

#!/usr/bin/env bash
set -euo pipefail

docker compose run --build --rm redis-load

bash scripts/redis-restore.sh

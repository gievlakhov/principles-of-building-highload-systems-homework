#!/usr/bin/env bash
set -euo pipefail

printf '\n=== Before restart ===\n'

docker compose exec -T redis redis-cli INFO persistence \
    | grep -E '^aof_enabled:|^aof_current_size:|^aof_last_write_status:'

printf '\n=== SET barrier + WAITAOF 1 0 5000 (same connection) ===\n'

aof_ack="$(docker compose exec -T redis redis-cli --raw <<'REDIS_COMMANDS'
SET hw4:aof-barrier ready
WAITAOF 1 0 5000
REDIS_COMMANDS
)"

printf '%s\n' "${aof_ack}"

if [[ "${aof_ack}" != $'OK\n1\n0' ]]; then
    printf 'AOF barrier was not acknowledged\n' >&2
    exit 1
fi

docker compose restart redis

for attempt in {1..30}; do
    if docker compose exec -T redis redis-cli ping | grep -q PONG; then
        break
    fi

    if [[ "${attempt}" -eq 30 ]]; then
        printf 'Redis did not become ready after restart\n' >&2
        exit 1
    fi

    sleep 1
done

docker compose run --rm redis-load check -addr redis:6379

printf '\n=== After restart ===\n'

docker compose exec -T redis redis-cli INFO persistence \
    | grep -E '^aof_enabled:|^aof_current_size:|^aof_last_write_status:'

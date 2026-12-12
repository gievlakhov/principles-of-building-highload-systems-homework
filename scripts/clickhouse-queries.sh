#!/usr/bin/env bash
set -euo pipefail

query_as_analyst() {
    local query_file="$1"

    docker compose exec -T \
        -e "ANALYST_PASSWORD=${ANALYST_PASSWORD:-local-analyst-2026}" \
        clickhouse bash -c '
            exec clickhouse-client \
                --user analyst_ro \
                --password "${ANALYST_PASSWORD}" \
                --format PrettyCompact \
                --queries-file "$1"
        ' -- "${query_file}"
}

for query in 01_hourly 02_top_users 03_quantiles; do
    printf '\n=== %s ===\n' "${query}"

    query_as_analyst "/queries/${query}.sql"
done

docker compose exec -T clickhouse bash -c '
    exec clickhouse-client \
        --password "${CLICKHOUSE_PASSWORD}" \
        --multiquery \
        --format PrettyCompact \
        --queries-file /queries/04_validate.sql
'

if readonly_result="$(docker compose exec -T \
    -e "ANALYST_PASSWORD=${ANALYST_PASSWORD:-local-analyst-2026}" \
    clickhouse bash -c '
        exec clickhouse-client \
            --user analyst_ro \
            --password "${ANALYST_PASSWORD}" \
            --query "INSERT INTO analytics.events SELECT * FROM analytics.events LIMIT 0"
    ' 2>&1)"; then
    printf 'FAIL: analyst_ro unexpectedly accepted an INSERT\n' >&2
    exit 1
fi

printf '%s\n' "${readonly_result}"

if ! grep -Eq 'READONLY|ACCESS_DENIED' <<< "${readonly_result}"; then
    exit 1
fi

printf '\nPASS: data invariants checked; analyst_ro INSERT was denied.\n'

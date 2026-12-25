set -euo pipefail

export COMPOSE_PROGRESS=plain
ARTIFACTS_DIR=${ARTIFACTS_DIR:-/tmp/hw3-artifacts}
mkdir -p "$ARTIFACTS_DIR"

status() {
    docker compose run --rm --no-deps -T inspect 2>/dev/null
}

wait_group() {
    local members=$1
    local drained=${2:-false}
    local report

    for ((attempt=0; attempt<90; attempt++)); do
        report=$(status) || report=""

        if [[ "$report" == *"group=Stable members=$members "* ]] && { [[ "$drained" == false ]] || [[ "$report" == *"lag=0"* ]]; }; then
            printf '%s\n' "$report"
            return 0
        fi

        sleep 1
    done

    printf 'Timed out waiting for group: %s\n' "$report" >&2
    return 1
}

prepare() {
    if [[ ! "$RUN_ID" =~ ^[a-zA-Z0-9_-]+$ ]]; then
        printf 'RUN_ID must contain only letters, digits, hyphens and underscores\n' >&2
        return 1
    fi

    docker compose stop producer-1 producer-2 producer-3 >"$ARTIFACTS_DIR/prepare.log" 2>&1
    wait_group 3 true >/dev/null
    docker compose up -d --no-deps --force-recreate consumer-1 consumer-2 consumer-3 >>"$ARTIFACTS_DIR/prepare.log" 2>&1
    wait_group 3 true >/dev/null
}

start_producers() {
    docker compose up -d --no-deps --force-recreate producer-1 producer-2 producer-3 >"$ARTIFACTS_DIR/$RUN_ID-start.log" 2>&1
}

wait_producers() {
    local containers
    local states
    local deadline=$((SECONDS + 240))
    containers=$(docker compose ps -a -q producer-1 producer-2 producer-3)

    while ((SECONDS < deadline)); do
        states=$(docker inspect --format '{{.State.Running}} {{.State.ExitCode}}' $containers)

        if grep -Eq '^false [1-9]' <<< "$states"; then
            docker compose logs --tail=10 producer-1 producer-2 producer-3 >&2
            return 1
        fi

        if ! grep -q '^true ' <<< "$states"; then
            printf '%s\n' "$states" >"$ARTIFACTS_DIR/$RUN_ID-exit.log"
            return 0
        fi

        sleep 1
    done

    printf 'Timed out waiting for producers\n' >&2
    return 1
}

verify_run() {
    docker compose --progress quiet run --rm --no-deps -T verify -run "$RUN_ID" -order "${1:-preserved}" -wait 4m
}

stamp() {
    printf 'gievlakhov %s\n' "$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
}

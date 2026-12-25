source "$(dirname "$0")/common.sh"

export RUN_ID=${RUN_ID:-consumer-$(date -u +%H%M%S)}
export KEY_MODE=user_id EVENTS_PER_PRODUCER=900 PRODUCER_RPS=20
export DELAY_1=20 DELAY_2=20 DELAY_3=20 PAUSE_AFTER_SINK_MS=15000

restore() {
    PAUSE_AFTER_SINK_MS=0 docker compose up -d --no-deps --force-recreate consumer-1 >>"$ARTIFACTS_DIR/$RUN_ID-restore.log" 2>&1
}

stamp
printf 'Hypothesis recorded in README.MD: rebalance, replay, deduplication, no loss.\n'
prepare
trap restore EXIT
printf '\n=== Before kill ===\n'
status
start_producers
marker=""

for ((attempt=0; attempt<100; attempt++)); do
    marker=$(docker compose logs --no-color consumer-1 2>/dev/null | grep 'after_sink_before_mark' | grep "run=$RUN_ID " || true)

    if [[ -n "$marker" ]]; then
        break
    fi

    sleep 0.1
done

if [[ -z "$marker" ]]; then
    printf 'Failure window not observed\n' >&2
    exit 1
fi

printf '%s\n' "$marker"
docker compose kill -s SIGKILL consumer-1
printf '\n=== After kill and rebalance ===\n'
wait_group 2
wait_producers
wait_group 2 true >/dev/null
docker compose logs --no-color consumer-2 consumer-3 >"$ARTIFACTS_DIR/$RUN_ID-rebalance.log"
grep -E 'claim started|duplicate discarded' "$ARTIFACTS_DIR/$RUN_ID-rebalance.log" || true
printf '\n=== Verification with two consumers ===\n'
verify_run | tee "$ARTIFACTS_DIR/$RUN_ID-verify.txt"

if ! grep -Eq 'duplicates_discarded=[1-9][0-9]*' "$ARTIFACTS_DIR/$RUN_ID-verify.txt"; then
    printf 'Expected duplicate delivery was not observed\n' >&2
    exit 1
fi

restore
trap - EXIT
wait_group 3 true >/dev/null
printf '\nPASS: killed consumer restored; group has 3 members; run=%s\n' "$RUN_ID"

source "$(dirname "$0")/common.sh"

prefix=${RUN_ID:-order-$(date -u +%H%M%S)}
export EVENTS_PER_PRODUCER=600 PRODUCER_RPS=20
export USERS_PER_PRODUCER=5
export DELAY_1=10 DELAY_2=40 DELAY_3=80 PAUSE_AFTER_SINK_MS=0

restore() {
    DELAY_1=20 DELAY_2=20 DELAY_3=20 docker compose up -d --no-deps --force-recreate consumer-1 consumer-2 consumer-3 >>"$ARTIFACTS_DIR/$prefix-restore.log" 2>&1
}

stamp
printf 'Hypothesis recorded in README.MD: key preserves user order; no key permits overtaking.\n'
printf 'Both runs: 20 events/s per producer, 5 users per pod, consumer delays=10/40/80ms.\n'
trap restore EXIT

for mode in user_id none; do
    export RUN_ID=$prefix-$mode KEY_MODE=$mode
    prepare
    printf '\n=== KEY_MODE=%s ===\n' "$mode"
    start_producers
    wait_producers
    expected=preserved

    if [[ "$mode" == none ]]; then
        expected=violated
    fi

    verify_run "$expected" | tee "$ARTIFACTS_DIR/$RUN_ID-verify.txt"
done

restore
trap - EXIT
wait_group 3 true >/dev/null
printf '\nPASS: both runs complete; comparison=%s\n' "$prefix"

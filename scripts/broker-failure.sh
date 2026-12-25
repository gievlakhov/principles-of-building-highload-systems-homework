source "$(dirname "$0")/common.sh"

export RUN_ID=${RUN_ID:-brokers-$(date -u +%H%M%S)}
export KEY_MODE=user_id EVENTS_PER_PRODUCER=900 PRODUCER_RPS=20
export DELAY_1=20 DELAY_2=20 DELAY_3=20 PAUSE_AFTER_SINK_MS=0

restore() {
    docker compose start kafka-2 kafka-3 >>"$ARTIFACTS_DIR/$RUN_ID-restore.log" 2>&1
}

counts() {
    docker compose exec -T postgres psql -U events -d events -Atc "SELECT 'generated=' || count(*) || ' acknowledged=' || count(*) FILTER (WHERE acknowledged) FROM generated_events WHERE run_id='$RUN_ID'"
}

stamp
printf 'Hypothesis recorded in README.MD: one broker tolerated, two block writes; recovery without loss.\n'
prepare
trap restore EXIT
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-leader-election.sh --bootstrap-server kafka-1:9092 --election-type PREFERRED --all-topic-partitions >"$ARTIFACTS_DIR/$RUN_ID-election.log" 2>&1
wait_group 3 true >/dev/null
start_producers
sleep 3
printf '\n=== Three brokers ===\n'
status
docker compose stop kafka-3
printf '\n=== One broker stopped ===\n'
reduced=false

for ((attempt=0; attempt<30; attempt++)); do
    report=$(status) || report=""

    if [[ -n "$report" ]] && ! grep -Eq '\[[^]]*3[^]]*\]' <<< "$report"; then
        printf '%s\n' "$report"
        reduced=true
        break
    fi

    sleep 1
done

if [[ "$reduced" != true ]]; then
    printf 'ISR did not shrink to the surviving brokers\n' >&2
    exit 1
fi

counts
sleep 4
counts
docker compose stop kafka-2
printf '\n=== Two brokers stopped ===\n'
sleep 8
counts
sleep 8
counts
docker compose logs --no-color --since=25s producer-1 producer-2 producer-3 >"$ARTIFACTS_DIR/$RUN_ID-producer-errors.log"
awk '/fewer in-sync replicas/ && n++ < 2' "$ARTIFACTS_DIR/$RUN_ID-producer-errors.log"
printf 'Two combined broker/controller nodes are down: controller quorum is also unavailable.\n'
restore
trap - EXIT
docker compose up -d --no-deps --wait --wait-timeout 120 kafka-2 kafka-3 >"$ARTIFACTS_DIR/$RUN_ID-recovery.log" 2>&1
printf '\n=== Brokers restored ===\n'
wait_producers
wait_group 3 true >/dev/null
verify_run | tee "$ARTIFACTS_DIR/$RUN_ID-verify.txt"
printf '\nPASS: broker failure and recovery; run=%s\n' "$RUN_ID"

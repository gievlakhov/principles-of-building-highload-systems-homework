CREATE TABLE producer_runs (
    run_id text NOT NULL,
    pod integer NOT NULL,
    users_count integer NOT NULL,
    generated bigint NOT NULL DEFAULT 0,
    finished boolean NOT NULL DEFAULT false,
    PRIMARY KEY (run_id, pod)
);

CREATE TABLE generated_events (
    event_id uuid PRIMARY KEY,
    run_id text NOT NULL,
    producer_pod integer NOT NULL,
    generation_index bigint NOT NULL,
    user_id text NOT NULL,
    seq bigint NOT NULL,
    poison boolean NOT NULL,
    body jsonb NOT NULL,
    acknowledged boolean NOT NULL DEFAULT false,
    partition_id integer,
    kafka_offset bigint,
    UNIQUE (run_id, producer_pod, generation_index),
    UNIQUE (run_id, user_id, seq)
);

CREATE INDEX generated_run ON generated_events (run_id);

CREATE TABLE sink_users (
    run_id text NOT NULL,
    user_id text NOT NULL,
    writes bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, user_id)
);

CREATE TABLE processed_events (
    event_id uuid PRIMARY KEY,
    run_id text NOT NULL,
    user_id text NOT NULL,
    seq bigint NOT NULL,
    consumer_pod integer NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL,
    kafka_offset bigint NOT NULL,
    write_order bigint NOT NULL,
    written_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX processed_run_user ON processed_events (run_id, user_id, write_order);

CREATE TABLE duplicate_counts (
    run_id text NOT NULL,
    consumer_pod integer NOT NULL,
    attempts bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, consumer_pod)
);

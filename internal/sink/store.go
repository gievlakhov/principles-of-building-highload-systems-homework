package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"hw3/internal/config"
	"hw3/internal/event"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	Pool *pgxpool.Pool
}

type Record struct {
	Event event.Event
	Body  []byte
}

type Position struct {
	Topic     string
	Partition int32
	Offset    int64
}

func Open(ctx context.Context) (*Store, error) {
	settings, err := pgxpool.ParseConfig("")
	if err != nil {
		return nil, fmt.Errorf("invalid PostgreSQL configuration")
	}

	password, err := os.ReadFile(config.Env("PGPASSWORD_FILE", "/run/secrets/postgres-password"))
	if err != nil {
		return nil, err
	}

	settings.ConnConfig.Password = strings.TrimSpace(string(password))
	settings.ConnConfig.ConnectTimeout = 5 * time.Second
	settings.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, settings)
	if err != nil {
		return nil, err
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()

		return nil, err
	}

	return &Store{Pool: pool}, nil
}

func (s *Store) LockProducer(ctx context.Context, run string, pod, users int) (*pgxpool.Conn, error) {
	connection, err := s.Pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}

	var locked bool
	err = connection.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", fmt.Sprintf("%s/%d", run, pod)).Scan(&locked)
	if err != nil || !locked {
		connection.Release()

		return nil, fmt.Errorf("producer ownership unavailable for %s/%d", run, pod)
	}

	_, err = connection.Exec(ctx, `INSERT INTO producer_runs (run_id, pod, users_count) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, run, pod, users)
	if err == nil {
		var stored int
		err = connection.QueryRow(ctx, "SELECT users_count FROM producer_runs WHERE run_id=$1 AND pod=$2", run, pod).Scan(&stored)
		if err == nil && stored != users {
			err = fmt.Errorf("cannot change users within a producer run")
		}
	}

	if err != nil {
		connection.Conn().Close(context.Background())
		connection.Release()

		return nil, err
	}

	return connection, nil
}

func (s *Store) Pending(ctx context.Context, run string, pod int) ([]Record, error) {
	rows, err := s.Pool.Query(ctx, `SELECT body FROM generated_events WHERE run_id=$1 AND producer_pod=$2 AND NOT acknowledged ORDER BY generation_index`, run, pod)
	if err != nil {
		return nil, err
	}

	defer rows.Close()
	var records []Record

	for rows.Next() {
		var record Record

		if err := rows.Scan(&record.Body); err != nil {
			return nil, err
		}

		if err := json.Unmarshal(record.Body, &record.Event); err != nil {
			return nil, err
		}

		records = append(records, record)
	}

	return records, rows.Err()
}

func (s *Store) Generate(ctx context.Context, run string, pod, users, limit int) ([]Record, bool, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, false, err
	}

	defer tx.Rollback(context.Background())
	var generated int64
	var finished bool

	err = tx.QueryRow(ctx, "SELECT generated, finished FROM producer_runs WHERE run_id=$1 AND pod=$2 FOR UPDATE", run, pod).Scan(&generated, &finished)
	if err != nil || finished {
		return nil, finished, err
	}

	count := users
	if limit > 0 && int64(count) > int64(limit)-generated {
		count = int(max(int64(limit)-generated, 0))
	}

	var records []Record

	for i := range count {
		index := generated + int64(i) + 1
		value := event.New(run, pod, users, index)
		body, err := json.Marshal(value)
		if err != nil {
			return nil, false, err
		}

		_, err = tx.Exec(ctx, `INSERT INTO generated_events (event_id, run_id, producer_pod, generation_index, user_id, seq, poison, body) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, value.ID, run, pod, index, value.UserID, value.Seq, index%50 == 0, body)
		if err != nil {
			return nil, false, err
		}

		records = append(records, Record{Event: value, Body: body})
	}

	_, err = tx.Exec(ctx, "UPDATE producer_runs SET generated=generated+$3 WHERE run_id=$1 AND pod=$2", run, pod, count)
	if err != nil {
		return nil, false, err
	}

	return records, count == 0, tx.Commit(ctx)
}

func (s *Store) Acknowledge(ctx context.Context, id string, partition int32, offset int64) error {
	_, err := s.Pool.Exec(ctx, "UPDATE generated_events SET acknowledged=true, partition_id=$2, kafka_offset=$3 WHERE event_id=$1", id, partition, offset)

	return err
}

func (s *Store) Finish(ctx context.Context, run string, pod int) error {
	_, err := s.Pool.Exec(ctx, "UPDATE producer_runs SET finished=true WHERE run_id=$1 AND pod=$2", run, pod)

	return err
}

func (s *Store) Save(ctx context.Context, value event.Event, run string, pod int, position Position) (bool, error) {
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}

	defer tx.Rollback(context.Background())

	_, err = tx.Exec(ctx, "INSERT INTO sink_users (run_id,user_id) VALUES ($1,$2) ON CONFLICT DO NOTHING", run, value.UserID)
	if err != nil {
		return false, err
	}

	var order int64

	if err := tx.QueryRow(ctx, "SELECT writes FROM sink_users WHERE run_id=$1 AND user_id=$2 FOR UPDATE", run, value.UserID).Scan(&order); err != nil {
		return false, err
	}

	result, err := tx.Exec(ctx, `INSERT INTO processed_events (event_id,run_id,user_id,seq,consumer_pod,topic,partition_id,kafka_offset,write_order) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT (event_id) DO NOTHING`, value.ID, run, value.UserID, value.Seq, pod, position.Topic, position.Partition, position.Offset, order+1)
	if err != nil {
		return false, err
	}

	duplicate := result.RowsAffected() == 0
	if duplicate {
		_, err = tx.Exec(ctx, `INSERT INTO duplicate_counts (run_id,consumer_pod,attempts) VALUES ($1,$2,1) ON CONFLICT (run_id,consumer_pod) DO UPDATE SET attempts=duplicate_counts.attempts+1`, run, pod)
	} else {
		_, err = tx.Exec(ctx, "UPDATE sink_users SET writes=writes+1 WHERE run_id=$1 AND user_id=$2", run, value.UserID)
	}

	if err != nil {
		return false, err
	}

	return duplicate, tx.Commit(ctx)
}

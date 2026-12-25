package verify

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"hw3/internal/event"
	"hw3/internal/kafka"
	"hw3/internal/sink"

	"github.com/IBM/sarama"
)

func Wait(ctx context.Context, store *sink.Store, client sarama.Client, group, run string) (kafka.Status, error) {
	var last string

	for {
		var count, finished int
		err := store.Pool.QueryRow(ctx, "SELECT count(*),count(*) FILTER (WHERE finished) FROM producer_runs WHERE run_id=$1", run).Scan(&count, &finished)
		if err != nil {
			return kafka.Status{}, err
		}

		if count == 3 && finished == 3 {
			status, err := kafka.Inspect(client, group)
			if err == nil && status.Lag() == 0 {
				return status, nil
			}

			last = fmt.Sprintf("lag=%d, error=%v", status.Lag(), err)
		} else {
			last = fmt.Sprintf("finished producers=%d/3", finished)
		}

		select {
		case <-ctx.Done():
			return kafka.Status{}, fmt.Errorf("verification incomplete (%s): %w", last, ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

func ReadSink(ctx context.Context, store *sink.Store, run string) ([]Expected, []Processed, int64, error) {
	rows, err := store.Pool.Query(ctx, `SELECT body,poison,acknowledged,COALESCE(partition_id,-1),COALESCE(kafka_offset,-1) FROM generated_events WHERE run_id=$1 ORDER BY user_id,seq`, run)
	if err != nil {
		return nil, nil, 0, err
	}

	var expected []Expected

	for rows.Next() {
		var value Expected
		var body []byte

		if err := rows.Scan(&body, &value.Poison, &value.Acknowledged, &value.Position.Partition, &value.Position.Offset); err != nil {
			rows.Close()

			return nil, nil, 0, err
		}

		if err := json.Unmarshal(body, &value.Event); err != nil {
			rows.Close()

			return nil, nil, 0, err
		}

		value.Position.Topic = "events"
		expected = append(expected, value)
	}

	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, 0, err
	}

	rows, err = store.Pool.Query(ctx, `SELECT event_id::text,user_id,seq,write_order,consumer_pod,topic,partition_id,kafka_offset FROM processed_events WHERE run_id=$1`, run)
	if err != nil {
		return nil, nil, 0, err
	}

	var processed []Processed

	for rows.Next() {
		var value Processed

		if err := rows.Scan(&value.ID, &value.UserID, &value.Seq, &value.Order, &value.Pod, &value.Position.Topic, &value.Position.Partition, &value.Position.Offset); err != nil {
			rows.Close()

			return nil, nil, 0, err
		}

		processed = append(processed, value)
	}

	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, 0, err
	}

	var duplicates int64
	err = store.Pool.QueryRow(ctx, "SELECT COALESCE(sum(attempts),0)::bigint FROM duplicate_counts WHERE run_id=$1", run).Scan(&duplicates)

	return expected, processed, duplicates, err
}

func ReadDLT(ctx context.Context, client sarama.Client, run string) ([]Dead, error) {
	consumer, err := sarama.NewConsumerFromClient(client)
	if err != nil {
		return nil, err
	}

	defer consumer.Close()
	partitions, err := client.Partitions("events.dlt")
	if err != nil {
		return nil, err
	}

	var result []Dead

	for _, partition := range partitions {
		values, err := readPartition(ctx, client, consumer, partition, run)
		if err != nil {
			return nil, err
		}

		result = append(result, values...)
	}

	return result, nil
}

func readPartition(ctx context.Context, client sarama.Client, consumer sarama.Consumer, partition int32, run string) ([]Dead, error) {
	end, err := client.GetOffset("events.dlt", partition, sarama.OffsetNewest)
	if err != nil {
		return nil, err
	}

	start, err := client.GetOffset("events.dlt", partition, sarama.OffsetOldest)
	if err != nil || start == end {
		return nil, err
	}

	reader, err := consumer.ConsumePartition("events.dlt", partition, start)
	if err != nil {
		return nil, err
	}

	defer reader.Close()
	var values []Dead

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case err := <-reader.Errors():
			if err != nil {
				return nil, err
			}
		case message, ok := <-reader.Messages():
			if !ok {
				return nil, fmt.Errorf("DLT reader closed before snapshot end")
			}

			value, payload, err := event.Decode(message.Value)
			if err != nil {
				return nil, fmt.Errorf("invalid DLT event: %w", err)
			}

			if payload.Run == run {
				headers := make(map[string]string)

				for _, header := range message.Headers {
					headers[string(header.Key)] = string(header.Value)
				}

				sourcePartition, err := strconv.ParseInt(headers["source-partition"], 10, 32)
				if err != nil {
					return nil, err
				}

				offset, err := strconv.ParseInt(headers["source-offset"], 10, 64)
				if err != nil {
					return nil, err
				}

				values = append(values, Dead{
					Event: value, Poison: payload.Poison, Reason: headers["error"], Attempts: headers["attempts"],
					Position: sink.Position{Topic: headers["source-topic"], Partition: int32(sourcePartition), Offset: offset},
				})
			}

			if message.Offset >= end-1 {
				return values, nil
			}
		}
	}
}

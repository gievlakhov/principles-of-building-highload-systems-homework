package producer

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"hw3/internal/kafka"
	"hw3/internal/sink"

	"github.com/IBM/sarama"
)

type Config struct {
	Run     string
	Pod     int
	Users   int
	RPS     int
	Limit   int
	KeyMode string
	Brokers []string
}

type journal interface {
	Acknowledge(context.Context, string, int32, int64) error
}

func Run(ctx context.Context, store *sink.Store, config Config) (runErr error) {
	if config.Pod < 1 || config.Pod > 3 || config.Users < 1 || config.Users > 1000 || config.RPS < 1 || config.RPS > 10000 || config.Run == "" || config.Limit < 0 || config.KeyMode != "user_id" && config.KeyMode != "none" {
		return fmt.Errorf("invalid producer configuration")
	}

	owner, err := store.LockProducer(ctx, config.Run, config.Pod, config.Users)
	if err != nil {
		return err
	}

	defer owner.Release()
	defer owner.Conn().Close(context.Background())

	settings := kafka.Config(fmt.Sprintf("producer-%d", config.Pod))
	settings.Producer.Retry.Max = 20
	settings.Producer.Partitioner = sarama.NewHashPartitioner
	if config.KeyMode == "none" {
		settings.Producer.Partitioner = sarama.NewRoundRobinPartitioner
	}

	client, err := sarama.NewAsyncProducer(config.Brokers, settings)
	if err != nil {
		return err
	}

	defer func() {
		if err := closeProducer(client); runErr == nil {
			runErr = err
		}
	}()

	slog.Info("producer started", "run", config.Run, "pod", config.Pod, "rps", config.RPS, "key_mode", config.KeyMode)
	var acknowledged int64

	for {
		operation, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		records, err := store.Pending(operation, config.Run, config.Pod)
		cancel()
		if err != nil {
			return err
		}

		if len(records) == 0 && ctx.Err() != nil {
			break
		}

		if len(records) == 0 {
			var finished bool
			records, finished, err = store.Generate(ctx, config.Run, config.Pod, config.Users, config.Limit)
			if err != nil {
				if ctx.Err() != nil {
					continue
				}

				return err
			}

			if finished {
				break
			}
		}

		budget := 90*time.Second + time.Duration(len(records))*time.Second/time.Duration(config.RPS)
		batchCtx, batchCancel := context.WithTimeout(context.Background(), budget)
		err = deliver(batchCtx, ctx, client, store, records, config)
		batchCancel()
		if err != nil {
			return err
		}

		acknowledged += int64(len(records))
		if acknowledged%int64(config.Users*10) == 0 {
			slog.Info("producer progress", "run", config.Run, "pod", config.Pod, "acknowledged", acknowledged)
		}
	}

	finishCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := store.Finish(finishCtx, config.Run, config.Pod); err != nil {
		return err
	}

	slog.Info("producer drained", "run", config.Run, "pod", config.Pod, "acknowledged", acknowledged)

	return nil
}

func deliver(ctx, generating context.Context, client sarama.AsyncProducer, store journal, records []sink.Record, config Config) error {
	for len(records) > 0 {
		failed, err := attempt(ctx, generating, client, store, records, config)
		if err != nil {
			return err
		}

		records = failed
		if len(records) > 0 {
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	return nil
}

func attempt(ctx, generating context.Context, client sarama.AsyncProducer, store journal, records []sink.Record, config Config) ([]sink.Record, error) {
	interval := time.Second / time.Duration(config.RPS)
	if generating.Err() != nil {
		interval = 0
	}

	timer := time.NewTimer(interval)
	defer timer.Stop()
	ready := false
	sent, completed := 0, 0
	var failed []sink.Record

	for completed < len(records) {
		var input chan<- *sarama.ProducerMessage
		var message *sarama.ProducerMessage

		if ready && sent < len(records) {
			record := records[sent]
			message = &sarama.ProducerMessage{Topic: "events", Value: sarama.ByteEncoder(record.Body), Metadata: record}
			if config.KeyMode == "user_id" {
				message.Key = sarama.StringEncoder(record.Event.UserID)
			}

			input = client.Input()
		}

		select {
		case <-timer.C:
			ready = true
		case input <- message:
			sent++
			ready = false
			if generating.Err() != nil {
				interval = 0
			}

			timer.Reset(interval)
		case result, ok := <-client.Successes():
			if !ok {
				return nil, fmt.Errorf("producer closed before delivery completed")
			}

			completed++
			record := result.Metadata.(sink.Record)
			if err := store.Acknowledge(ctx, record.Event.ID, result.Partition, result.Offset); err != nil {
				return nil, err
			}
		case failure, ok := <-client.Errors():
			if !ok {
				return nil, fmt.Errorf("producer closed before delivery completed")
			}

			completed++
			record := failure.Msg.Metadata.(sink.Record)
			slog.Error("produce failed; event retained for retry", "run", config.Run, "event_id", record.Event.ID, "error", failure.Err)
			failed = append(failed, record)
		case <-ctx.Done():
			return nil, fmt.Errorf("delivery not completed: %w", ctx.Err())
		}
	}

	return failed, nil
}

func closeProducer(client sarama.AsyncProducer) error {
	client.AsyncClose()
	successes := client.Successes()
	failures := client.Errors()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()

	for successes != nil || failures != nil {
		select {
		case <-timer.C:
			return fmt.Errorf("producer shutdown timed out; unacknowledged events remain in journal")
		case _, ok := <-successes:
			if !ok {
				successes = nil
			}
		case failure, ok := <-failures:
			if !ok {
				failures = nil
			} else {
				slog.Error("producer shutdown delivery error", "error", failure.Err)
			}
		}
	}

	return nil
}

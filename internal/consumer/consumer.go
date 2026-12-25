package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"hw3/internal/event"
	"hw3/internal/kafka"
	"hw3/internal/sink"

	"github.com/IBM/sarama"
)

type Config struct {
	Pod         int
	Delay       time.Duration
	Pause       time.Duration
	Group       string
	Brokers     []string
	CommitEvery int
}

type Handler struct {
	store interface {
		Save(context.Context, event.Event, string, int, sink.Position) (bool, error)
	}
	dlt      sarama.SyncProducer
	config   Config
	cancel   context.CancelFunc
	commitMu sync.Mutex
	paused   atomic.Bool
}

func Run(ctx context.Context, store *sink.Store, config Config) error {
	if config.Pod < 1 || config.Pod > 3 || config.CommitEvery < 1 || config.Delay < 0 || config.Delay > 5*time.Second || config.Pause > 30*time.Second {
		return fmt.Errorf("invalid consumer configuration")
	}

	settings := kafka.Config(fmt.Sprintf("consumer-%d", config.Pod))
	group, err := sarama.NewConsumerGroup(config.Brokers, config.Group, settings)
	if err != nil {
		return err
	}

	defer group.Close()

	dlt, err := sarama.NewSyncProducer(config.Brokers, kafka.Config(fmt.Sprintf("dlt-%d", config.Pod)))
	if err != nil {
		return err
	}

	defer dlt.Close()

	go func() {
		for err := range group.Errors() {
			slog.Error("consumer group error", "pod", config.Pod, "error", err)
		}
	}()

	handler := &Handler{store: store, dlt: dlt, config: config}

	for ctx.Err() == nil {
		sessionCtx, cancel := context.WithCancel(ctx)
		handler.cancel = cancel
		err := group.Consume(sessionCtx, []string{"events"}, handler)
		cancel()
		if err != nil {
			slog.Error("consume session ended", "pod", config.Pod, "error", err)
		}

		if ctx.Err() == nil {
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
			}
		}
	}

	return nil
}

func (h *Handler) Setup(session sarama.ConsumerGroupSession) error {
	slog.Info("partitions assigned", "pod", h.config.Pod, "generation", session.GenerationID(), "claims", session.Claims())

	return nil
}

func (h *Handler) Cleanup(session sarama.ConsumerGroupSession) error {
	h.commit(session)
	slog.Info("partitions released after final commit", "pod", h.config.Pod, "generation", session.GenerationID())

	return nil
}

func (h *Handler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	slog.Info("claim started", "pod", h.config.Pod, "partition", claim.Partition(), "initial_offset", claim.InitialOffset())
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	processed := 0

	for {
		select {
		case <-session.Context().Done():
			return nil
		case <-ticker.C:
			if processed > 0 {
				h.commit(session)
				processed = 0
			}
		case message, ok := <-claim.Messages():
			if !ok {
				return nil
			}

			if err := h.process(session.Context(), message); err != nil {
				if session.Context().Err() == nil {
					slog.Error("event not marked; restarting session", "pod", h.config.Pod, "partition", message.Partition, "offset", message.Offset, "error", err)
				}

				h.cancel()

				return nil
			}

			if session.Context().Err() != nil {
				return nil
			}

			session.MarkMessage(message, "")
			processed++
			if processed >= h.config.CommitEvery {
				h.commit(session)
				processed = 0
			}
		}
	}
}

func (h *Handler) commit(session sarama.ConsumerGroupSession) {
	h.commitMu.Lock()
	defer h.commitMu.Unlock()

	session.Commit()
}

func (h *Handler) process(ctx context.Context, message *sarama.ConsumerMessage) error {
	value, payload, decodeErr := event.Decode(message.Value)
	var processingErr error

	for attempt := 1; attempt <= 3; attempt++ {
		if err := wait(ctx, h.config.Delay); err != nil {
			return err
		}

		processingErr = decodeErr
		if processingErr == nil && payload.Poison {
			processingErr = fmt.Errorf("poison event")
		}

		if processingErr == nil {
			break
		}

		slog.Warn("processing attempt failed", "pod", h.config.Pod, "event_id", value.ID, "attempt", attempt, "error", processingErr)
	}

	if processingErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		_, _, err := h.dlt.SendMessage(&sarama.ProducerMessage{
			Topic: "events.dlt", Key: sarama.ByteEncoder(message.Key), Value: sarama.ByteEncoder(message.Value),
			Headers: []sarama.RecordHeader{
				{Key: []byte("error"), Value: []byte(processingErr.Error())},
				{Key: []byte("source-topic"), Value: []byte(message.Topic)},
				{Key: []byte("source-partition"), Value: []byte(strconv.Itoa(int(message.Partition)))},
				{Key: []byte("source-offset"), Value: []byte(strconv.FormatInt(message.Offset, 10))},
				{Key: []byte("attempts"), Value: []byte("3")},
			},
		})
		if err == nil {
			slog.Info("DLT acknowledged", "pod", h.config.Pod, "run", payload.Run, "event_id", value.ID, "partition", message.Partition, "offset", message.Offset)
		}

		return err
	}

	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	duplicate, err := h.store.Save(writeCtx, value, payload.Run, h.config.Pod, sink.Position{Topic: message.Topic, Partition: message.Partition, Offset: message.Offset})
	cancel()
	if err != nil {
		return err
	}

	if duplicate {
		slog.Info("duplicate discarded", "pod", h.config.Pod, "run", payload.Run, "event_id", value.ID, "partition", message.Partition, "offset", message.Offset)
	}

	if h.config.Pause > 0 && h.paused.CompareAndSwap(false, true) {
		slog.Info("after_sink_before_mark", "pod", h.config.Pod, "run", payload.Run, "event_id", value.ID, "partition", message.Partition, "offset", message.Offset)

		return wait(ctx, h.config.Pause)
	}

	return nil
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

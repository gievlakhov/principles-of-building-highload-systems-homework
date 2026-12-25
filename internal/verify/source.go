package verify

import (
	"context"
	"fmt"
	"time"

	"hw3/internal/event"
	"hw3/internal/sink"

	"github.com/IBM/sarama"
)

func CheckSources(ctx context.Context, client sarama.Client, processed []Processed, dead []Dead) error {
	positions := make(map[int32]map[int64]string)
	add := func(position sink.Position, id string) error {
		if position.Topic != "events" || position.Partition < 0 || position.Offset < 0 {
			return fmt.Errorf("invalid source position")
		}

		if positions[position.Partition] == nil {
			positions[position.Partition] = make(map[int64]string)
		}

		old, exists := positions[position.Partition][position.Offset]
		if exists && old != id {
			return fmt.Errorf("conflicting source identities")
		}

		positions[position.Partition][position.Offset] = id

		return nil
	}

	for _, value := range processed {
		if err := add(value.Position, value.ID); err != nil {
			return err
		}
	}

	for _, value := range dead {
		if err := add(value.Position, value.Event.ID); err != nil {
			return err
		}
	}

	reader, err := sarama.NewConsumerFromClient(client)
	if err != nil {
		return err
	}

	defer reader.Close()

	for partition, offsets := range positions {
		if err := checkPartition(ctx, reader, partition, offsets); err != nil {
			return err
		}
	}

	return nil
}

func checkPartition(ctx context.Context, reader sarama.Consumer, partition int32, offsets map[int64]string) error {
	start := int64(1<<63 - 1)

	for offset := range offsets {
		start = min(start, offset)
	}

	claim, err := reader.ConsumePartition("events", partition, start)
	if err != nil {
		return err
	}

	defer claim.Close()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	for len(offsets) > 0 {
		select {
		case <-ctx.Done():
			return fmt.Errorf("source records not found: %w", ctx.Err())
		case err := <-claim.Errors():
			if err != nil {
				return err
			}
		case message, ok := <-claim.Messages():
			if !ok {
				return fmt.Errorf("source reader closed unexpectedly")
			}

			id, exists := offsets[message.Offset]
			if !exists {
				continue
			}

			value, _, err := event.Decode(message.Value)
			if err != nil || value.ID != id {
				return fmt.Errorf("source mismatch at partition=%d offset=%d", partition, message.Offset)
			}

			delete(offsets, message.Offset)
		}
	}

	return nil
}

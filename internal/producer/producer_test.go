package producer

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"hw3/internal/event"
	"hw3/internal/sink"

	"github.com/IBM/sarama"
)

type closingProducer struct {
	sarama.AsyncProducer
	input     chan *sarama.ProducerMessage
	successes chan *sarama.ProducerMessage
	failures  chan *sarama.ProducerError
	closed    bool
}

func (p *closingProducer) Input() chan<- *sarama.ProducerMessage {
	return p.input
}

func (p *closingProducer) AsyncClose() {
	p.closed = true
}

func (p *closingProducer) Successes() <-chan *sarama.ProducerMessage {
	return p.successes
}

func (p *closingProducer) Errors() <-chan *sarama.ProducerError {
	return p.failures
}

func TestCloseDrainsBothChannels(t *testing.T) {
	client := &closingProducer{
		successes: make(chan *sarama.ProducerMessage, 2),
		failures:  make(chan *sarama.ProducerError, 1),
	}

	client.successes <- &sarama.ProducerMessage{}
	client.successes <- &sarama.ProducerMessage{}
	client.failures <- &sarama.ProducerError{Err: errors.New("delivery failed")}
	close(client.successes)
	close(client.failures)

	if err := closeProducer(client); err != nil {
		t.Fatal(err)
	}

	if !client.closed || len(client.successes) != 0 || len(client.failures) != 0 {
		t.Fatal("shutdown did not drain producer results")
	}
}

func TestCloseHasDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &closingProducer{successes: make(chan *sarama.ProducerMessage), failures: make(chan *sarama.ProducerError)}
		start := time.Now()
		err := closeProducer(client)
		if err == nil || time.Since(start) != 15*time.Second {
			t.Fatalf("shutdown error=%v elapsed=%s", err, time.Since(start))
		}
	})
}

type memoryJournal map[string]int

func (j memoryJournal) Acknowledge(_ context.Context, id string, _ int32, _ int64) error {
	j[id]++

	return nil
}

func TestDeliveryDrainsResultsDuringSendAndPreservesRetryID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &closingProducer{
			input: make(chan *sarama.ProducerMessage), successes: make(chan *sarama.ProducerMessage), failures: make(chan *sarama.ProducerError),
		}

		records := []sink.Record{
			{Event: event.New("test", 1, 3, 1)},
			{Event: event.New("test", 1, 3, 2)},
			{Event: event.New("test", 1, 3, 3)},
		}

		attempts := make(map[string]int)
		finished := make(chan struct{})

		go func() {
			defer close(finished)

			for message := range client.input {
				record := message.Metadata.(sink.Record)
				attempts[record.Event.ID]++
				if record.Event.ID == records[0].Event.ID && attempts[record.Event.ID] == 1 {
					client.failures <- &sarama.ProducerError{Msg: message, Err: errors.New("temporary failure")}
				} else {
					client.successes <- message
				}
			}
		}()

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		journal := make(memoryJournal)
		err := deliver(ctx, ctx, client, journal, records, Config{RPS: 1000, KeyMode: "user_id", Run: "test"})
		close(client.input)
		<-finished

		if err != nil {
			t.Fatal(err)
		}

		if len(journal) != 3 || attempts[records[0].Event.ID] != 2 {
			t.Fatalf("acknowledgements=%v attempts=%v", journal, attempts)
		}

		for _, record := range records {
			if journal[record.Event.ID] != 1 {
				t.Fatal("event acknowledged more than once")
			}
		}
	})
}

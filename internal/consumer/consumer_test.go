package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"hw3/internal/event"
	"hw3/internal/sink"

	"github.com/IBM/sarama"
)

type fakeSink struct {
	calls atomic.Int64
	err   error
}

func (s *fakeSink) Save(context.Context, event.Event, string, int, sink.Position) (bool, error) {
	s.calls.Add(1)

	return false, s.err
}

type fakeDLT struct {
	sarama.SyncProducer
	calls   int
	message *sarama.ProducerMessage
	err     error
}

func (p *fakeDLT) SendMessage(message *sarama.ProducerMessage) (int32, int64, error) {
	p.calls++
	p.message = message

	return 0, 0, p.err
}

type fakeSession struct {
	sarama.ConsumerGroupSession
	ctx    context.Context
	marked int
}

func (s *fakeSession) Context() context.Context {
	return s.ctx
}

func (s *fakeSession) MarkMessage(*sarama.ConsumerMessage, string) {
	s.marked++
}

func (s *fakeSession) Commit() {}

type fakeClaim struct {
	sarama.ConsumerGroupClaim
	messages chan *sarama.ConsumerMessage
}

func (c *fakeClaim) Partition() int32 {
	return 0
}

func (c *fakeClaim) InitialOffset() int64 {
	return 0
}

func (c *fakeClaim) Messages() <-chan *sarama.ConsumerMessage {
	return c.messages
}

func TestPoisonDLTAndMarking(t *testing.T) {
	for _, failed := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		store := &fakeSink{}
		dlt := &fakeDLT{}
		if failed {
			dlt.err = errors.New("DLT unavailable")
		}

		handler := &Handler{store: store, dlt: dlt, cancel: cancel, config: Config{Pod: 1, Delay: 5 * time.Millisecond, CommitEvery: 10}}
		value := event.New("test", 1, 1, 50)
		body, _ := json.Marshal(value)
		claim := &fakeClaim{messages: make(chan *sarama.ConsumerMessage, 1)}
		claim.messages <- &sarama.ConsumerMessage{Topic: "events", Partition: 0, Offset: 49, Value: body}
		close(claim.messages)
		session := &fakeSession{ctx: ctx}
		start := time.Now()

		if err := handler.ConsumeClaim(session, claim); err != nil {
			t.Fatal(err)
		}

		cancel()
		if store.calls.Load() != 0 || dlt.calls != 1 || time.Since(start) < 15*time.Millisecond {
			t.Fatal("poison did not get three attempts before DLT")
		}

		if failed && session.marked != 0 || !failed && session.marked != 1 {
			t.Fatalf("failed=%v marked=%d", failed, session.marked)
		}

		headers := make(map[string]string)

		for _, header := range dlt.message.Headers {
			headers[string(header.Key)] = string(header.Value)
		}

		if headers["source-offset"] != "49" || headers["source-topic"] != "events" || headers["source-partition"] != "0" || headers["attempts"] != "3" || headers["error"] == "" {
			t.Fatalf("invalid DLT headers: %v", headers)
		}
	}
}

func TestSinkFailureDoesNotSkipMessage(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	store := &fakeSink{err: errors.New("database unavailable")}
	dlt := &fakeDLT{}
	handler := &Handler{store: store, dlt: dlt, cancel: cancel, config: Config{Pod: 1, CommitEvery: 10}}
	claim := &fakeClaim{messages: make(chan *sarama.ConsumerMessage, 2)}

	for seq := int64(1); seq <= 2; seq++ {
		body, _ := json.Marshal(event.New("test", 1, 1, seq))
		claim.messages <- &sarama.ConsumerMessage{Topic: "events", Value: body, Offset: seq - 1}
	}

	close(claim.messages)
	session := &fakeSession{ctx: ctx}
	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatal(err)
	}

	if session.marked != 0 || store.calls.Load() != 1 || dlt.calls != 0 || ctx.Err() == nil {
		t.Fatal("sink failure must cancel the session without marking or sending to DLT")
	}
}

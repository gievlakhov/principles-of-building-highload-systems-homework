package event

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type Event struct {
	ID         string          `json:"event_id"`
	UserID     string          `json:"user_id"`
	Type       string          `json:"type"`
	Seq        int64           `json:"seq"`
	ProducedAt time.Time       `json:"produced_at"`
	Payload    json.RawMessage `json:"payload"`
}

type Payload struct {
	Run    string `json:"run"`
	Poison bool   `json:"poison"`
	Amount int64  `json:"amount"`
}

func New(run string, pod, users int, index int64) Event {
	types := []string{"page_view", "add_to_cart", "purchase"}
	payload, _ := json.Marshal(Payload{Run: run, Poison: index%50 == 0, Amount: index % 10000})

	return Event{
		ID: uuid.NewString(), UserID: fmt.Sprintf("%s/p%d/u%02d", run, pod, (index-1)%int64(users)+1),
		Type: types[(index-1)%3], Seq: (index-1)/int64(users) + 1,
		ProducedAt: time.Now().UTC(), Payload: payload,
	}
}

func Decode(data []byte) (Event, Payload, error) {
	var value Event
	var payload Payload

	if err := json.Unmarshal(data, &value); err != nil {
		return value, payload, err
	}

	if _, err := uuid.Parse(value.ID); err != nil {
		return value, payload, fmt.Errorf("invalid event ID: %w", err)
	}

	if value.UserID == "" || value.Seq < 1 || value.ProducedAt.IsZero() {
		return value, payload, fmt.Errorf("invalid event identity or timestamp")
	}

	if value.Type != "page_view" && value.Type != "add_to_cart" && value.Type != "purchase" {
		return value, payload, fmt.Errorf("invalid event type %q", value.Type)
	}

	if err := json.Unmarshal(value.Payload, &payload); err != nil || payload.Run == "" {
		return value, payload, fmt.Errorf("invalid event payload")
	}

	return value, payload, nil
}

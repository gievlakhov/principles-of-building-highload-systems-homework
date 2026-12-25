package event

import (
	"encoding/json"
	"testing"
)

func TestUserOwnershipSequencesAndPoison(t *testing.T) {
	owners := make(map[string]int)
	sequences := make(map[string]int64)
	ids := make(map[string]bool)
	poison := 0

	for pod := 1; pod <= 3; pod++ {
		for index := int64(1); index <= 600; index++ {
			value := New("test", pod, 6, index)
			body, err := json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}

			decoded, payload, err := Decode(body)
			if err != nil || decoded.ID != value.ID || payload.Run != "test" {
				t.Fatalf("invalid event: %v", err)
			}

			if ids[value.ID] || owners[value.UserID] != 0 && owners[value.UserID] != pod || value.Seq != sequences[value.UserID]+1 {
				t.Fatalf("identity or sequence violated: %+v", value)
			}

			ids[value.ID] = true
			owners[value.UserID] = pod
			sequences[value.UserID] = value.Seq
			if payload.Poison {
				poison++
			}
		}
	}

	if len(owners) != 18 || poison != 36 {
		t.Fatalf("users=%d poison=%d", len(owners), poison)
	}
}

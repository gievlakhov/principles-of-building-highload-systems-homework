package verify

import (
	"fmt"
	"io"
	"sort"

	"hw3/internal/event"
	"hw3/internal/sink"
)

type Expected struct {
	Event        event.Event
	Poison       bool
	Acknowledged bool
	Position     sink.Position
}

type Processed struct {
	ID       string
	UserID   string
	Seq      int64
	Order    int64
	Pod      int
	Position sink.Position
}

type Dead struct {
	Event    event.Event
	Poison   bool
	Position sink.Position
	Reason   string
	Attempts string
}

type User struct {
	ID         string
	Expected   int
	Sink       int
	DLT        int
	Missing    int
	Violations int
}

type Report struct {
	Run           string
	Expected      int
	Acknowledged  int
	Sink          int
	DLT           int
	DLTDuplicates int
	Duplicates    int64
	Missing       int
	Invalid       int
	Violations    int
	Users         []User
	Examples      []string
}

func Analyze(run string, expected []Expected, processed []Processed, dead []Dead, duplicates int64) Report {
	report := Report{Run: run, Expected: len(expected), Duplicates: duplicates}
	index := make(map[string]Expected)
	users := make(map[string]*User)
	seen := make(map[string]bool)
	dltSeen := make(map[string]bool)
	sequences := make(map[string]map[int64]bool)

	for _, value := range expected {
		index[value.Event.ID] = value
		if users[value.Event.UserID] == nil {
			users[value.Event.UserID] = &User{ID: value.Event.UserID}
			sequences[value.Event.UserID] = make(map[int64]bool)
		}

		users[value.Event.UserID].Expected++
		if sequences[value.Event.UserID][value.Event.Seq] {
			report.Invalid++
		}

		sequences[value.Event.UserID][value.Event.Seq] = true
		if value.Acknowledged {
			report.Acknowledged++
		}
	}

	for user, values := range sequences {
		for seq := int64(1); seq <= int64(users[user].Expected); seq++ {
			if !values[seq] {
				report.Invalid++
			}
		}
	}

	sort.Slice(processed, func(i, j int) bool {
		if processed[i].UserID == processed[j].UserID {
			return processed[i].Order < processed[j].Order
		}

		return processed[i].UserID < processed[j].UserID
	})
	maximum := make(map[string]int64)

	for _, value := range processed {
		original, ok := index[value.ID]
		if !ok || original.Poison || value.UserID != original.Event.UserID || value.Seq != original.Event.Seq || value.Position.Topic != "events" || seen[value.ID] {
			report.Invalid++

			continue
		}

		seen[value.ID] = true
		report.Sink++
		user := users[value.UserID]
		user.Sink++
		if value.Seq < maximum[value.UserID] {
			user.Violations++
			report.Violations++
			if len(report.Examples) < 3 {
				report.Examples = append(report.Examples, fmt.Sprintf("user=%s seq=%d saved after seq=%d (pod=%d partition=%d offset=%d)", value.UserID, value.Seq, maximum[value.UserID], value.Pod, value.Position.Partition, value.Position.Offset))
			}
		}

		maximum[value.UserID] = max(maximum[value.UserID], value.Seq)
	}

	for _, value := range dead {
		original, ok := index[value.Event.ID]
		if !ok || !original.Poison || !value.Poison || value.Event.UserID != original.Event.UserID || value.Event.Seq != original.Event.Seq || value.Position.Topic != "events" || value.Position.Partition < 0 || value.Position.Offset < 0 || value.Reason == "" || value.Attempts != "3" {
			report.Invalid++

			continue
		}

		if dltSeen[value.Event.ID] {
			report.DLTDuplicates++

			continue
		}

		dltSeen[value.Event.ID] = true
		seen[value.Event.ID] = true
		report.DLT++
		users[value.Event.UserID].DLT++
	}

	for _, value := range expected {
		if !seen[value.Event.ID] {
			report.Missing++
			users[value.Event.UserID].Missing++
		}
	}

	for _, user := range users {
		report.Users = append(report.Users, *user)
	}

	sort.Slice(report.Users, func(i, j int) bool {
		return report.Users[i].ID < report.Users[j].ID
	})

	return report
}

func (r Report) Check(order string) error {
	if r.Expected == 0 || r.Acknowledged != r.Expected || r.Missing != 0 || r.Invalid != 0 {
		return fmt.Errorf("event completeness or integrity failed")
	}

	if order == "preserved" && r.Violations != 0 || order == "violated" && r.Violations == 0 {
		return fmt.Errorf("unexpected ordering result: expected %s, violations=%d", order, r.Violations)
	}

	return nil
}

func (r Report) Print(w io.Writer) {
	fmt.Fprintf(w, "run=%s generated=%d acknowledged=%d sink=%d dlt=%d\n", r.Run, r.Expected, r.Acknowledged, r.Sink, r.DLT)
	fmt.Fprintf(w, "missing=%d invalid=%d duplicates_discarded=%d dlt_duplicates=%d order_violations=%d\n", r.Missing, r.Invalid, r.Duplicates, r.DLTDuplicates, r.Violations)
	fmt.Fprintln(w, "user                          expected  sink  dlt  missing  out_of_order")

	for _, user := range r.Users {
		fmt.Fprintf(w, "%-29s %-9d %-5d %-4d %-8d %d\n", user.ID, user.Expected, user.Sink, user.DLT, user.Missing, user.Violations)
	}

	for _, example := range r.Examples {
		fmt.Fprintln(w, example)
	}
}

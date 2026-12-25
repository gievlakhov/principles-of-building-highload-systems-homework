package kafka

import (
	"fmt"
	"io"
	"sort"

	"github.com/IBM/sarama"
)

type Partition struct {
	ID        int32
	Leader    int32
	ISR       []int32
	End       int64
	Committed int64
	Owner     string
}

type Status struct {
	State      string
	Members    int
	Partitions []Partition
}

func Inspect(client sarama.Client, group string) (Status, error) {
	admin, err := sarama.NewClusterAdminFromClient(client)
	if err != nil {
		return Status{}, err
	}

	topics, err := admin.DescribeTopics([]string{"events"})
	if err != nil {
		return Status{}, err
	}

	if len(topics) != 1 || topics[0].Err != sarama.ErrNoError {
		return Status{}, fmt.Errorf("events topic unavailable")
	}

	groups, err := admin.DescribeConsumerGroups([]string{group})
	if err != nil {
		return Status{}, err
	}

	if len(groups) != 1 || groups[0].Err != sarama.ErrNoError {
		return Status{}, fmt.Errorf("consumer group unavailable")
	}

	status := Status{State: groups[0].State, Members: len(groups[0].Members)}
	owners := make(map[int32]string)

	for _, member := range groups[0].Members {
		assignment, err := member.GetMemberAssignment()
		if err != nil {
			return status, err
		}

		if assignment != nil {
			for _, partition := range assignment.Topics["events"] {
				owners[partition] = member.ClientId
			}
		}
	}

	var ids []int32

	for _, partition := range topics[0].Partitions {
		ids = append(ids, partition.ID)
	}

	offsets, err := admin.ListConsumerGroupOffsets(group, map[string][]int32{"events": ids})
	if err != nil {
		return status, err
	}

	if offsets.GroupError() != sarama.ErrNoError {
		return status, offsets.GroupError()
	}

	for _, partition := range topics[0].Partitions {
		if partition.Err != sarama.ErrNoError {
			return status, partition.Err
		}

		end, err := client.GetOffset("events", partition.ID, sarama.OffsetNewest)
		if err != nil {
			return status, err
		}

		block := offsets.GetGroupBlock(group, "events", partition.ID)
		if block == nil {
			block = offsets.GetBlock("events", partition.ID)
		}

		committed := int64(0)
		if block != nil {
			if block.Err != sarama.ErrNoError {
				return status, block.Err
			}

			committed = max(block.Offset, 0)
		}

		status.Partitions = append(status.Partitions, Partition{
			ID: partition.ID, Leader: partition.Leader, ISR: partition.Isr, End: end,
			Committed: committed, Owner: owners[partition.ID],
		})
	}

	sort.Slice(status.Partitions, func(i, j int) bool {
		return status.Partitions[i].ID < status.Partitions[j].ID
	})

	return status, nil
}

func (s Status) Lag() int64 {
	var total int64

	for _, partition := range s.Partitions {
		total += max(partition.End-partition.Committed, 0)
	}

	return total
}

func (s Status) Print(w io.Writer) {
	fmt.Fprintf(w, "group=%s members=%d lag=%d\n", s.State, s.Members, s.Lag())
	fmt.Fprintln(w, "partition  leader  ISR        committed  end       owner")

	for _, partition := range s.Partitions {
		fmt.Fprintf(w, "%-10d %-7d %-10s %-10d %-9d %s\n", partition.ID, partition.Leader, fmt.Sprint(partition.ISR), partition.Committed, partition.End, partition.Owner)
	}
}

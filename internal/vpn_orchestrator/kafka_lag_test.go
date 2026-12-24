package vpn_orchestrator

import (
	"context"
	"net"
	"reflect"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol/listoffsets"
	"github.com/segmentio/kafka-go/protocol/metadata"
	"github.com/segmentio/kafka-go/protocol/offsetfetch"
)

// fakeBroker отвечает на запросы offset'ов так же, как Kafka: про партиции, не
// перечисленные в запросе, ответа нет.
type fakeBroker struct {
	first, last []int64 // по партициям единственного топика
	committed   []int64 // -1 — группа в партиции ещё ничего не закоммитила
}

const fakeTopic = "vpn.commands"

func (b fakeBroker) RoundTrip(_ context.Context, _ net.Addr, req kafkago.Request) (kafkago.Response, error) {
	const unknownTopic = 3
	switch r := req.(type) {
	case *metadata.Request:
		topic := metadata.ResponseTopic{Name: r.TopicNames[0]}
		if topic.Name != fakeTopic {
			topic.ErrorCode = unknownTopic
		} else {
			for p := range b.last {
				topic.Partitions = append(topic.Partitions, metadata.ResponsePartition{PartitionIndex: int32(p)})
			}
		}
		return &metadata.Response{Topics: []metadata.ResponseTopic{topic}}, nil
	case *offsetfetch.Request:
		res := &offsetfetch.Response{}
		for _, t := range r.Topics {
			topic := offsetfetch.ResponseTopic{Name: t.Name}
			for _, p := range t.PartitionIndexes {
				topic.Partitions = append(topic.Partitions, offsetfetch.ResponsePartition{PartitionIndex: p, CommittedOffset: b.committed[p]})
			}
			if len(topic.Partitions) > 0 {
				res.Topics = append(res.Topics, topic)
			}
		}
		return res, nil
	case *listoffsets.Request:
		topic := listoffsets.ResponseTopic{Topic: r.Topics[0].Topic}
		for _, p := range r.Topics[0].Partitions {
			offset := b.last[p.Partition]
			if p.Timestamp == kafkago.FirstOffset {
				offset = b.first[p.Partition]
			}
			topic.Partitions = append(topic.Partitions, listoffsets.ResponsePartition{Partition: p.Partition, Timestamp: p.Timestamp, Offset: offset})
		}
		return &listoffsets.Response{Topics: []listoffsets.ResponseTopic{topic}}, nil
	}
	panic("unexpected request")
}

func TestFetchConsumerLag(t *testing.T) {
	client := &kafkago.Client{Addr: kafkago.TCP("kafka:9092"), Transport: fakeBroker{
		first:     []int64{100, 40, 7, 0, 500},
		last:      []int64{150, 90, 7, 0, 500},
		committed: []int64{147, 90, -1, -1, 510},
	}}

	got, err := fetchConsumerLag(context.Background(), client, lagTarget{"vpn-node-agent-n1", fakeTopic})
	if err != nil {
		t.Fatal(err)
	}
	want := map[int]int64{
		0: 3,
		1: 0,
		2: 0, // закоммиченного нет, и старые сообщения уже удалены: отставать не от чего
		3: 0, // в партицию ещё не писали
		4: 0, // топик пересоздан, закоммиченный offset впереди
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("lag = %v, want %v", got, want)
	}
}

// Группа ещё ни разу не читала топик: отставание — всё, что в нём лежит.
func TestFetchConsumerLagWithoutCommits(t *testing.T) {
	client := &kafkago.Client{Addr: kafkago.TCP("kafka:9092"), Transport: fakeBroker{
		first: []int64{100}, last: []int64{160}, committed: []int64{-1},
	}}
	got, err := fetchConsumerLag(context.Background(), client, lagTarget{"new-group", fakeTopic})
	if err != nil {
		t.Fatal(err)
	}
	if got[0] != 60 {
		t.Fatalf("lag = %v, want 60", got)
	}
}

func TestFetchConsumerLagUnknownTopic(t *testing.T) {
	client := &kafkago.Client{Addr: kafkago.TCP("kafka:9092"), Transport: fakeBroker{}}
	if _, err := fetchConsumerLag(context.Background(), client, lagTarget{"g", "no.such.topic"}); err == nil || !strings.Contains(err.Error(), "Unknown Topic") {
		t.Fatalf("err = %v, want unknown topic", err)
	}
}

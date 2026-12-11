package broker_test

import (
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
)

func TestReaderConfigMapsStartOffsets(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		start broker.StartOffset
		want  int64
	}{
		{"first offset", broker.FirstOffset, kafka.FirstOffset},
		{"last offset", broker.LastOffset, kafka.LastOffset},
		{"unset falls back to the first offset", 0, kafka.FirstOffset},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			config := broker.ReaderConfigOf(broker.ConsumerParams{StartOffset: tc.start})
			if config.StartOffset != tc.want {
				t.Fatalf("expected start offset %d, got %d", tc.want, config.StartOffset)
			}
		})
	}
}

func TestReaderConfigCommitsSynchronouslyUnlessIntervalIsSet(t *testing.T) {
	t.Parallel()

	synchronous := broker.ReaderConfigOf(broker.ConsumerParams{StartOffset: broker.FirstOffset})
	if synchronous.CommitInterval != 0 {
		t.Fatalf("expected a synchronous commit by default, got interval %s", synchronous.CommitInterval)
	}

	batched := broker.ReaderConfigOf(broker.ConsumerParams{StartOffset: broker.LastOffset, CommitInterval: 2 * time.Second})
	if batched.CommitInterval != 2*time.Second {
		t.Fatalf("expected the batched commit interval to be passed through, got %s", batched.CommitInterval)
	}
}

func TestReaderConfigKeepsTopicGroupAndBrokers(t *testing.T) {
	t.Parallel()

	params := broker.ConsumerParams{Brokers: []string{"broker:9094"}, Topic: "topic", GroupID: "group"}
	config := broker.ReaderConfigOf(params)

	if len(config.Brokers) != 1 || config.Brokers[0] != "broker:9094" || config.Topic != "topic" || config.GroupID != "group" {
		t.Fatalf("unexpected reader config: %+v", config)
	}

	if config.ErrorLogger == nil {
		t.Fatal("expected the reader to report client errors through the logger")
	}
}

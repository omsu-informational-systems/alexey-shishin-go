package broker_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
)

func TestErrorLoggerLogsWarnAndRecordsLivenessError(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	liveness := broker.NewLivenessChecker("kafka-producer")

	broker.NewTestErrorLogger(logger, liveness, "consumer", "topic-a")("partition read failed: %v", "connection refused")

	checked := liveness.Check(context.Background())

	status, detail := checked.Status, checked.Details
	if status != "DOWN" || detail != broker.UnavailableDetails {
		t.Fatalf("expected DOWN with generic details, got %v %q", status, detail)
	}

	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "topic-a") ||
		!strings.Contains(buf.String(), "connection refused") {
		t.Fatalf("unexpected log: %s", buf.String())
	}
}

func TestCloseAfterErrorLoggerRecordsRecovery(t *testing.T) {
	t.Parallel()

	liveness := broker.NewLivenessChecker("registration-reader")
	c := broker.NewTestConsumer(&fakeReader{}, "t", "g", nil, liveness, 1, time.Millisecond, time.Millisecond)

	broker.NewTestErrorLogger(nil, liveness, "consumer", "t")("Failed to join group: %v", "broker restart")

	if status := liveness.Check(context.Background()).Status; status != "DOWN" {
		t.Fatalf("expected DOWN after client error, got %v", status)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if status := liveness.Check(context.Background()).Status; status != "UP" {
		t.Fatalf("expected UP after clean close, got %v", status)
	}
}

func TestFetchAfterErrorLoggerRecordsRecovery(t *testing.T) {
	t.Parallel()

	liveness := broker.NewLivenessChecker("candle-reader")
	c := broker.NewTestConsumer(&fakeReader{}, "t", "g", nil, liveness, 1, time.Millisecond, time.Millisecond)

	broker.NewTestErrorLogger(nil, liveness, "consumer", "t")("Unable to establish connection: %v", "refused")

	if _, err := c.Fetch(context.Background()); err != nil {
		t.Fatalf("fetch: %v", err)
	}

	if status := liveness.Check(context.Background()).Status; status != "UP" {
		t.Fatalf("expected UP after successful fetch, got %v", status)
	}
}

func TestCloseTwiceIsSafe(t *testing.T) {
	t.Parallel()

	r := &fakeReader{}

	c := broker.NewTestConsumer(r, "t", "g", nil, nil, 1, time.Millisecond, time.Millisecond)
	if err := c.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

func TestMessageFromKafkaIsCommittableWithSourceCoordinates(t *testing.T) {
	t.Parallel()

	m := broker.DecodeKafkaMessage(kafkaMessageForTest())
	if !m.IsCommittable() {
		t.Fatalf("expected a fetched message to be committable")
	}

	if m.SourceOffset() != 42 || m.SourcePartition() != 3 {
		t.Fatalf("lost source coordinates: offset=%d partition=%d", m.SourceOffset(), m.SourcePartition())
	}
}

func TestBuiltMessageIsNotCommittable(t *testing.T) {
	t.Parallel()

	if broker.NewMessage("t", []byte("k"), []byte("v")).IsCommittable() {
		t.Fatalf("expected a message without source not to be committable")
	}
}

func kafkaMessageForTest() kafka.Message {
	return kafka.Message{Topic: "t", Key: []byte("k"), Value: []byte("v"), Offset: 42, Partition: 3}
}

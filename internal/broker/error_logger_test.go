package broker

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

func TestErrorLoggerLogsWarnAndRecordsLivenessError(t *testing.T) {
	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	liveness := NewLivenessChecker("kafka-producer")

	errorLogger(logger, liveness, "consumer", "topic-a")("partition read failed: %v", "connection refused")

	status, detail := liveness.Check(context.Background())
	if status != "DOWN" || detail != unavailableDetails {
		t.Fatalf("expected DOWN with generic details, got %v %q", status, detail)
	}

	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "topic-a") ||
		!strings.Contains(buf.String(), "connection refused") {
		t.Fatalf("unexpected log: %s", buf.String())
	}
}

func TestCloseAfterErrorLoggerRecordsRecovery(t *testing.T) {
	liveness := NewLivenessChecker("registration-reader")
	c := newKafkaConsumer(&fakeReader{}, "t", "g", nil, liveness, 1, time.Millisecond, time.Millisecond)

	errorLogger(nil, liveness, "consumer", "t")("Failed to join group: %v", "broker restart")

	if status, _ := liveness.Check(context.Background()); status != "DOWN" {
		t.Fatalf("expected DOWN after client error, got %v", status)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if status, _ := liveness.Check(context.Background()); status != "UP" {
		t.Fatalf("expected UP after clean close, got %v", status)
	}
}

func TestFetchAfterErrorLoggerRecordsRecovery(t *testing.T) {
	liveness := NewLivenessChecker("candle-reader")
	c := newKafkaConsumer(&fakeReader{}, "t", "g", nil, liveness, 1, time.Millisecond, time.Millisecond)

	errorLogger(nil, liveness, "consumer", "t")("Unable to establish connection: %v", "refused")

	if _, err := c.Fetch(context.Background()); err != nil {
		t.Fatalf("fetch: %v", err)
	}

	if status, _ := liveness.Check(context.Background()); status != "UP" {
		t.Fatalf("expected UP after successful fetch, got %v", status)
	}
}

func TestCloseTwiceIsSafe(t *testing.T) {
	r := &fakeReader{}

	c := newKafkaConsumer(r, "t", "g", nil, nil, 1, time.Millisecond, time.Millisecond)
	if err := c.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

func TestMessageFromKafkaIsCommittableWithSourceCoordinates(t *testing.T) {
	m := messageFromKafka(kafkaMessageForTest())
	if !m.committable() {
		t.Fatalf("expected a fetched message to be committable")
	}

	if m.source.Offset != 42 || m.source.Partition != 3 {
		t.Fatalf("lost source coordinates: %+v", m.source)
	}
}

func TestBuiltMessageIsNotCommittable(t *testing.T) {
	if NewMessage("t", []byte("k"), []byte("v")).committable() {
		t.Fatalf("expected a message without source not to be committable")
	}
}

func kafkaMessageForTest() kafka.Message {
	return kafka.Message{Topic: "t", Key: []byte("k"), Value: []byte("v"), Offset: 42, Partition: 3}
}

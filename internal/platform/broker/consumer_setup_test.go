package broker_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
)

func fastRetryParams(liveness *broker.LivenessChecker) broker.ConsumerParams {
	return broker.ConsumerParams{
		Topic:      "account.registration.result",
		Liveness:   liveness,
		BackoffMin: time.Millisecond,
		BackoffMax: time.Millisecond,
	}
}

func TestAwaitTopicRetriesUntilBrokerIsBackAndMarksLivenessDownMeanwhile(t *testing.T) {
	t.Parallel()

	liveness := broker.NewLivenessChecker("registration-reader")
	calls := 0

	var (
		statusDuringRetries  []string
		detailsDuringRetries []string
	)

	verify := func(ctx context.Context) error {
		calls++
		if calls > 1 {
			checked := liveness.Check(ctx)
			status, details := checked.Status, checked.Details
			statusDuringRetries = append(statusDuringRetries, string(status))
			detailsDuringRetries = append(detailsDuringRetries, details)
		}

		if calls < 4 {
			return errors.New("broker unreachable")
		}

		return nil
	}

	if err := broker.AwaitKafkaTopic(context.Background(), fastRetryParams(liveness), verify); err != nil {
		t.Fatalf("expected success once the broker is back, got %v", err)
	}

	if calls != 4 {
		t.Fatalf("expected 4 verify attempts, got %d", calls)
	}

	for i, status := range statusDuringRetries {
		if status != "DOWN" {
			t.Fatalf("retry %d: expected liveness DOWN while the broker is unreachable, got %s", i+1, status)
		}

		if detailsDuringRetries[i] != broker.UnavailableDetails {
			t.Fatalf("retry %d: expected generic details without the client error, got %q", i+1, detailsDuringRetries[i])
		}
	}

	status := liveness.Check(context.Background()).Status
	if status != "UP" {
		t.Fatalf("expected liveness UP after recovery, got %s", status)
	}
}

func TestAwaitTopicLeavesLivenessUntouchedOnFirstTrySuccess(t *testing.T) {
	t.Parallel()

	liveness := broker.NewLivenessChecker("candle-reader")

	if err := broker.AwaitKafkaTopic(context.Background(), fastRetryParams(liveness), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	status := liveness.Check(context.Background()).Status
	if status != "UNKNOWN" {
		t.Fatalf("expected liveness UNKNOWN until the reader really fetched, got %s", status)
	}
}

func TestAwaitTopicStopsWhenContextIsDone(t *testing.T) {
	t.Parallel()

	liveness := broker.NewLivenessChecker("registration-reader")
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0

	verify := func(context.Context) error {
		calls++
		if calls == 3 {
			cancel()
		}

		return errors.New("broker unreachable")
	}

	err := broker.AwaitKafkaTopic(ctx, fastRetryParams(liveness), verify)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if calls != 3 {
		t.Fatalf("expected no attempts after cancellation, got %d calls", calls)
	}
}

func TestNewKafkaConsumerFailsFastWithoutBrokers(t *testing.T) {
	t.Parallel()

	_, err := broker.NewKafkaConsumer(context.Background(), broker.ConsumerParams{Topic: "topic", GroupID: "group"})
	if !errors.Is(err, broker.ErrNoBrokers) {
		t.Fatalf("expected ErrNoBrokers as a non-retried configuration error, got %v", err)
	}
}

func TestVerifyTopicExistsTriesEveryBootstrapServer(t *testing.T) {
	t.Parallel()

	var lc net.ListenConfig

	probe, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	unreachable := probe.Addr().String()

	if closeErr := probe.Close(); closeErr != nil {
		t.Fatalf("close probe listener: %v", closeErr)
	}

	live, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = live.Close() }()

	accepted := make(chan struct{}, 1)

	go func() {
		conn, acceptErr := live.Accept()
		if acceptErr != nil {
			return
		}

		accepted <- struct{}{}

		_ = conn.Close()
	}()

	dialer := &kafka.Dialer{Timeout: 2 * time.Second}

	verifyErr := broker.VerifyKafkaTopicExists(context.Background(), dialer, []string{unreachable, live.Addr().String()}, "topic")
	if verifyErr == nil {
		t.Fatalf("expected an error: no real kafka behind the addresses")
	}

	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatalf("second bootstrap server was never dialed after the first one failed")
	}

	for _, addr := range []string{unreachable, live.Addr().String()} {
		if !strings.Contains(verifyErr.Error(), addr) {
			t.Fatalf("expected the error to mention %s, got %q", addr, verifyErr.Error())
		}
	}
}

func TestVerifyTopicExistsRejectsEmptyBrokerList(t *testing.T) {
	t.Parallel()

	if err := broker.VerifyKafkaTopicExists(context.Background(), nil, nil, "topic"); !errors.Is(err, broker.ErrNoBrokers) {
		t.Fatalf("expected broker.ErrNoBrokers, got %v", err)
	}
}

package broker_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
)

type stubConsumer struct {
	mu       sync.Mutex
	closes   int
	closeErr error
}

func (*stubConsumer) Fetch(context.Context) (broker.Message, error) { return broker.Message{}, nil }

func (*stubConsumer) Commit(context.Context, broker.Message) error { return nil }

func (*stubConsumer) Prime(context.Context) (broker.Message, bool) { return broker.Message{}, false }

func (*stubConsumer) Ready() bool { return true }

func (c *stubConsumer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.closes++

	return c.closeErr
}

func (c *stubConsumer) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.closes
}

type recordingOpener struct {
	mu       sync.Mutex
	params   []broker.ConsumerParams
	consumer *stubConsumer
	created  []*stubConsumer
	err      error
}

func (o *recordingOpener) open(_ context.Context, params broker.ConsumerParams) (broker.Consumer, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.params = append(o.params, params)

	if o.err != nil {
		return nil, o.err
	}

	if o.consumer != nil {
		return o.consumer, nil
	}

	fresh := &stubConsumer{}
	o.created = append(o.created, fresh)

	return fresh, nil
}

func newTestClient(opener *recordingOpener, logger *slog.Logger) *broker.Client {
	writer := &fakeWriter{}
	client := broker.NewClient(broker.ClientParams{
		Brokers:  []string{"broker-1:9092", "broker-2:9092"},
		GroupID:  "vwap-group",
		Dialer:   &kafka.Dialer{},
		Producer: broker.NewTestProducer(writer, logger, nil, 1, time.Millisecond, time.Millisecond),
		Logger:   logger,
	})
	client.SetOpener(opener.open)

	return client
}

func TestOpenConsumerBuildsGroupIDAndParametersFromSpec(t *testing.T) {
	t.Parallel()

	opener := &recordingOpener{consumer: &stubConsumer{}}
	client := newTestClient(opener, nil)
	liveness := broker.NewLivenessChecker("candle-reader")

	_, err := client.OpenConsumer(context.Background(), broker.ConsumerSpec{
		Topic:          "market.candle.closed",
		GroupSuffix:    "candles",
		StartOffset:    broker.FirstOffset,
		CommitInterval: 2 * time.Second,
		Liveness:       liveness,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(opener.params) != 1 {
		t.Fatalf("expected one consumer to be opened, got %d", len(opener.params))
	}

	got := opener.params[0]

	if got.GroupID != "vwap-group.candles" {
		t.Errorf("group id = %q, want vwap-group.candles", got.GroupID)
	}

	if got.Topic != "market.candle.closed" || got.StartOffset != broker.FirstOffset || got.CommitInterval != 2*time.Second {
		t.Errorf("spec was not forwarded: %+v", got)
	}

	if len(got.Brokers) != 2 || got.Dialer == nil || got.Liveness != broker.LivenessRecorder(liveness) {
		t.Errorf("client settings were not forwarded: %+v", got)
	}
}

func TestOpenConsumerLeavesLivenessUnsetWhenSpecHasNone(t *testing.T) {
	t.Parallel()

	opener := &recordingOpener{consumer: &stubConsumer{}}
	client := newTestClient(opener, nil)

	if _, err := client.OpenConsumer(context.Background(), broker.ConsumerSpec{Topic: "t", GroupSuffix: "s"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if opener.params[0].Liveness != nil {
		t.Fatalf("expected a nil liveness recorder, got %#v", opener.params[0].Liveness)
	}
}

func TestOpenConsumerReturnsOpenerErrorAndRegistersNothing(t *testing.T) {
	t.Parallel()

	opener := &recordingOpener{err: errors.New("topic missing"), consumer: &stubConsumer{}}
	client := newTestClient(opener, nil)

	consumer, err := client.OpenConsumer(context.Background(), broker.ConsumerSpec{Topic: "t", GroupSuffix: "s"})
	if err == nil || err.Error() != "topic missing" {
		t.Fatalf("expected the opener error, got %v", err)
	}

	if consumer != nil {
		t.Fatalf("expected no consumer on error, got %#v", consumer)
	}

	client.CloseConsumers()

	if opener.consumer.closeCount() != 0 {
		t.Fatalf("a consumer that failed to open must not be closed, got %d closes", opener.consumer.closeCount())
	}
}

func TestCloseConsumersClosesEveryOpenedConsumerOnce(t *testing.T) {
	t.Parallel()

	first, second := &stubConsumer{}, &stubConsumer{}
	opener := &recordingOpener{consumer: first}
	client := newTestClient(opener, nil)

	if _, err := client.OpenConsumer(context.Background(), broker.ConsumerSpec{Topic: "a", GroupSuffix: "a"}); err != nil {
		t.Fatalf("open first: %v", err)
	}

	opener.consumer = second

	if _, err := client.OpenConsumer(context.Background(), broker.ConsumerSpec{Topic: "b", GroupSuffix: "b"}); err != nil {
		t.Fatalf("open second: %v", err)
	}

	client.CloseConsumers()
	client.CloseConsumers()

	if first.closeCount() != 1 || second.closeCount() != 1 {
		t.Fatalf("each consumer must be closed once, got %d and %d", first.closeCount(), second.closeCount())
	}
}

func TestConsumerOpenedAfterCloseConsumersIsClosedOnceAndReportsErrClosed(t *testing.T) {
	t.Parallel()

	late := &stubConsumer{}
	opener := &recordingOpener{consumer: late}
	client := newTestClient(opener, nil)

	client.CloseConsumers()

	consumer, err := client.OpenConsumer(context.Background(), broker.ConsumerSpec{Topic: "t", GroupSuffix: "s"})
	if !errors.Is(err, broker.ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}

	if consumer != nil {
		t.Fatalf("expected no consumer after close, got %#v", consumer)
	}

	if late.closeCount() != 1 {
		t.Fatalf("a late consumer must be closed exactly once, got %d", late.closeCount())
	}
}

func TestCloseConsumersWarnsAboutFailedCloses(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	opener := &recordingOpener{consumer: &stubConsumer{closeErr: errors.New("close boom")}}
	client := newTestClient(opener, logger)

	if _, err := client.OpenConsumer(context.Background(), broker.ConsumerSpec{Topic: "t", GroupSuffix: "s"}); err != nil {
		t.Fatalf("open: %v", err)
	}

	client.CloseConsumers()

	if !strings.Contains(logBuf.String(), "reader close failed") || !strings.Contains(logBuf.String(), "close boom") {
		t.Fatalf("expected a warning about the failed close, got %s", logBuf.String())
	}

	if _, err := client.OpenConsumer(context.Background(), broker.ConsumerSpec{Topic: "t", GroupSuffix: "s"}); !errors.Is(err, broker.ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}

	if !strings.Contains(logBuf.String(), "late reader close failed") {
		t.Fatalf("expected a warning about the failed late close, got %s", logBuf.String())
	}
}

func TestConcurrentOpenAndCloseConsumersNeverLeaveAnOpenReader(t *testing.T) {
	t.Parallel()

	const attempts = 50

	opener := &recordingOpener{}
	client := newTestClient(opener, nil)

	var group sync.WaitGroup

	for range attempts {
		group.Add(1)

		go func() {
			defer group.Done()

			_, _ = client.OpenConsumer(context.Background(), broker.ConsumerSpec{Topic: "t", GroupSuffix: "s"})
		}()
	}

	client.CloseConsumers()
	group.Wait()
	client.CloseConsumers()

	if len(opener.created) != attempts {
		t.Fatalf("expected %d consumers to be opened, got %d", attempts, len(opener.created))
	}

	for i, consumer := range opener.created {
		if consumer.closeCount() != 1 {
			t.Fatalf("consumer %d was closed %d times, want exactly once", i, consumer.closeCount())
		}
	}
}

func TestClientExposesAndClosesItsProducer(t *testing.T) {
	t.Parallel()

	writer := &fakeWriter{}
	producer := broker.NewTestProducer(writer, nil, nil, 1, time.Millisecond, time.Millisecond)
	client := broker.NewClient(broker.ClientParams{Producer: producer})

	event := eventstest.NewEnvelope("account.service.heartbeat", "corr-1", "vwap-reversion", nil, samplePayload{})

	if err := client.Producer().Produce(context.Background(), "topic", "key", event); err != nil {
		t.Fatalf("produce through the client: %v", err)
	}

	if len(writer.lastMsgs) != 1 {
		t.Fatalf("expected the message to reach the producer, got %d", len(writer.lastMsgs))
	}

	if err := client.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if !writer.closed {
		t.Fatal("closing the client must close the producer")
	}
}

package broker_test

import (
	"context"
	"errors"
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
)

type fakeReader struct {
	fetchFailTimes  int
	fetchCalls      int
	fetchErr        error
	commitFailTimes int
	commitCalls     int
	rebalances      int64
	closed          bool
	toReturn        kafka.Message
}

func (f *fakeReader) FetchMessage(_ context.Context) (kafka.Message, error) {
	f.fetchCalls++
	if f.fetchCalls <= f.fetchFailTimes {
		if f.fetchErr != nil {
			return kafka.Message{}, f.fetchErr
		}

		return kafka.Message{}, errors.New("transient fetch failure")
	}

	return f.toReturn, nil
}

func (f *fakeReader) CommitMessages(_ context.Context, _ ...kafka.Message) error {
	f.commitCalls++
	if f.commitCalls <= f.commitFailTimes {
		return errors.New("transient commit failure")
	}

	return nil
}

func (f *fakeReader) Stats() kafka.ReaderStats {
	rebalances := f.rebalances
	f.rebalances = 0

	return kafka.ReaderStats{Rebalances: rebalances}
}

func (f *fakeReader) Close() error {
	f.closed = true

	return nil
}

func TestFetchSucceedsAfterTransientRetries(t *testing.T) {
	t.Parallel()

	r := &fakeReader{fetchFailTimes: 2, toReturn: kafka.Message{Topic: "market.candle.closed", Value: []byte("{}")}}
	liveness := broker.NewLivenessChecker("candle-reader")
	c := broker.NewTestConsumer(r, "market.candle.closed", "group.candles", nil, liveness, 5, time.Millisecond, time.Millisecond)

	msg, err := c.Fetch(context.Background())
	if err != nil {
		t.Fatalf("expected success after retries, got error: %v", err)
	}

	if r.fetchCalls != 3 {
		t.Fatalf("expected 3 attempts, got %d", r.fetchCalls)
	}

	if msg.Topic != "market.candle.closed" {
		t.Fatalf("unexpected topic: %q", msg.Topic)
	}

	status := liveness.Check(context.Background()).Status
	if status != "UP" {
		t.Fatalf("expected liveness UP, got %s", status)
	}
}

func TestPrimeTriggersExactlyOneUnderlyingFetchCallEvenOnFailure(t *testing.T) {
	t.Parallel()

	r := &fakeReader{fetchFailTimes: 100}
	c := broker.NewTestConsumer(r, "topic", "group", nil, nil, 5, time.Millisecond, time.Millisecond)

	_, ok := c.Prime(context.Background())
	if ok {
		t.Fatalf("expected Prime to report no message on failure")
	}

	if r.fetchCalls != 1 {
		t.Fatalf("expected Prime to call the underlying reader exactly once (to trigger lazy start), got %d calls", r.fetchCalls)
	}
}

func TestPrimeReturnsMessageAndRecordsLivenessOnSuccess(t *testing.T) {
	t.Parallel()

	r := &fakeReader{toReturn: kafka.Message{Topic: "account.registration.result", Value: []byte("{}")}}
	liveness := broker.NewLivenessChecker("registration-reader")
	c := broker.NewTestConsumer(r, "account.registration.result", "group.registration", nil, liveness, 5, time.Millisecond, time.Millisecond)

	msg, ok := c.Prime(context.Background())
	if !ok {
		t.Fatalf("expected Prime to succeed")
	}

	if msg.Topic != "account.registration.result" {
		t.Fatalf("unexpected topic: %q", msg.Topic)
	}

	if r.fetchCalls != 1 {
		t.Fatalf("expected exactly 1 underlying fetch call, got %d", r.fetchCalls)
	}

	status := liveness.Check(context.Background()).Status
	if status != "UP" {
		t.Fatalf("expected liveness UP after a successful prime, got %s", status)
	}
}

func TestFetchGivesUpAfterMaxAttemptsAndRecordsDown(t *testing.T) {
	t.Parallel()

	r := &fakeReader{fetchFailTimes: 100}
	liveness := broker.NewLivenessChecker("candle-reader")
	c := broker.NewTestConsumer(r, "market.candle.closed", "group.candles", nil, liveness, 3, time.Millisecond, time.Millisecond)

	_, err := c.Fetch(context.Background())
	if err == nil {
		t.Fatalf("expected error after exhausting attempts")
	}

	if r.fetchCalls != 3 {
		t.Fatalf("expected exactly 3 attempts, got %d", r.fetchCalls)
	}

	status := liveness.Check(context.Background()).Status
	if status != "DOWN" {
		t.Fatalf("expected liveness DOWN, got %s", status)
	}
}

func TestFetchDoesNotRetryOnContextCancelled(t *testing.T) {
	t.Parallel()

	r := &fakeReader{fetchFailTimes: 100, fetchErr: context.Canceled}
	c := broker.NewTestConsumer(r, "topic", "group", nil, nil, 5, time.Millisecond, time.Millisecond)

	_, err := c.Fetch(context.Background())
	if err == nil {
		t.Fatalf("expected error")
	}

	if r.fetchCalls != 1 {
		t.Fatalf("expected a single attempt on context cancellation, got %d", r.fetchCalls)
	}
}

func TestCommitRetriesOnTransientFailureThenSucceeds(t *testing.T) {
	t.Parallel()

	r := &fakeReader{commitFailTimes: 2}
	c := broker.NewTestConsumer(r, "topic", "group", nil, nil, 5, time.Millisecond, time.Millisecond)

	if err := c.Commit(context.Background(), broker.DecodeKafkaMessage(kafkaMessageForTest())); err != nil {
		t.Fatalf("expected success after retries, got %v", err)
	}

	if r.commitCalls != 3 {
		t.Fatalf("expected 3 attempts, got %d", r.commitCalls)
	}
}

func TestCommitRejectsMessageWithoutSourceAndNeverCallsReader(t *testing.T) {
	t.Parallel()

	r := &fakeReader{}
	c := broker.NewTestConsumer(r, "topic", "group", nil, nil, 5, time.Millisecond, time.Millisecond)

	err := c.Commit(context.Background(), broker.NewMessage("topic", []byte("k"), []byte("v")))
	if !errors.Is(err, broker.ErrUncommittable) {
		t.Fatalf("expected ErrUncommittable, got %v", err)
	}

	if r.commitCalls != 0 {
		t.Fatalf("expected no CommitMessages call, got %d", r.commitCalls)
	}
}

func TestCommitOfFetchedMessageReachesReaderCommitMessages(t *testing.T) {
	t.Parallel()

	r := &fakeReader{toReturn: kafka.Message{Topic: "market.candle.closed", Value: []byte("{}")}}
	c := broker.NewTestConsumer(r, "market.candle.closed", "group.candles", nil, nil, 5, time.Millisecond, time.Millisecond)

	msg, err := c.Fetch(context.Background())
	if err != nil {
		t.Fatalf("unexpected fetch error: %v", err)
	}

	if err := c.Commit(context.Background(), msg); err != nil {
		t.Fatalf("unexpected commit error: %v", err)
	}

	if r.commitCalls != 1 {
		t.Fatalf("expected the message returned by Fetch to reach reader.CommitMessages exactly once, got %d calls", r.commitCalls)
	}
}

func TestReadyReflectsRebalanceCount(t *testing.T) {
	t.Parallel()

	r := &fakeReader{rebalances: 0}
	c := broker.NewTestConsumer(r, "topic", "group", nil, nil, 5, time.Millisecond, time.Millisecond)

	if c.Ready() {
		t.Fatalf("expected not ready before any rebalance")
	}

	r.rebalances = 1

	if !c.Ready() {
		t.Fatalf("expected ready after a rebalance (partition assignment) happened")
	}
}

func TestReadyStaysTrueAfterStatsCounterIsReset(t *testing.T) {
	t.Parallel()

	r := &fakeReader{rebalances: 1}
	c := broker.NewTestConsumer(r, "topic", "group", nil, nil, 5, time.Millisecond, time.Millisecond)

	if !c.Ready() {
		t.Fatalf("expected ready after a rebalance")
	}

	if r.Stats().Rebalances != 0 {
		t.Fatalf("fake reader must model kafka-go: Stats() resets the rebalance counter on every read")
	}

	if !c.Ready() {
		t.Fatalf("expected readiness to stay latched once observed, even though Stats() no longer reports the rebalance")
	}
}

func TestFetchDoesNotRecordLivenessDownWhenCallerContextIsDone(t *testing.T) {
	t.Parallel()

	r := &fakeReader{fetchFailTimes: 100, fetchErr: context.DeadlineExceeded}
	liveness := broker.NewLivenessChecker("registration-reader")
	c := broker.NewTestConsumer(r, "topic", "group", nil, liveness, 5, time.Millisecond, time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := c.Fetch(ctx); err == nil {
		t.Fatalf("expected error")
	}

	status := liveness.Check(context.Background()).Status
	if status != "UNKNOWN" {
		t.Fatalf("expected liveness untouched when the caller gave up, got %s", status)
	}
}

func TestConsumerCloseClosesUnderlyingReader(t *testing.T) {
	t.Parallel()

	r := &fakeReader{}
	c := broker.NewTestConsumer(r, "topic", "group", nil, nil, 5, time.Millisecond, time.Millisecond)

	if err := c.Close(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !r.closed {
		t.Fatalf("expected underlying reader to be closed")
	}
}

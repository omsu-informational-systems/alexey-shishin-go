package ledger

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func transientFailure(operation string) error {
	return fmt.Errorf("postgres: %s: %w: %w", operation, ErrUnavailable, errors.New("connection refused"))
}

func retryClearing(next candleHandler, sleeps *[]time.Duration, clear func()) *RetryingHandler {
	handler := newRetrying(next, sleeps)
	record := handler.sleep
	handler.sleep = func(ctx context.Context, d time.Duration) error {
		clear()
		return record(ctx, d)
	}
	return handler
}

func retryingDecision(t *testing.T, retrying *RetryingHandler, n int, price float64) error {
	t.Helper()
	env, payload := candleOf(n, price)
	return retrying.HandleCandle(context.Background(), env, payload)
}

func publicationsOf(p *pipeline, sourceEventID string) int {
	count := 0
	for _, event := range p.publisher.events {
		if event.CausationID != nil && *event.CausationID == sourceEventID {
			count++
		}
	}
	return count
}

func TestRetryAfterTransientSaveFailurePublishesOnceAndMatchesUninterruptedRun(t *testing.T) {
	p := newPipeline(t)
	reference := newReversion(t)
	var sleeps []time.Duration

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	referenceDigest(t, reference, 1, 100)

	p.store.saveDecisionErr = transientFailure("save decision")
	if err := retryingDecision(t, newRetrying(p.handler, &sleeps), 2, 90); err != nil {
		t.Fatalf("expected the retry to succeed, got %v", err)
	}

	if len(sleeps) != 1 {
		t.Fatalf("expected one backoff sleep, got %d", len(sleeps))
	}
	if got := publicationsOf(p, "candle-2"); got != 1 {
		t.Fatalf("expected exactly one publication for the retried candle, got %d", got)
	}
	got := decisionDigest(t, p.publisher.last(t))
	if want := referenceDigest(t, reference, 2, 90); got != want {
		t.Fatalf("expected the retried decision to match an uninterrupted run\ngot:  %s\nwant: %s", got, want)
	}
}

func TestRetryAfterTransientLookupFailureLeavesStateUntouched(t *testing.T) {
	p := newPipeline(t)
	reference := newReversion(t)
	var sleeps []time.Duration

	p.store.findErr = transientFailure("find candle")
	retrying := retryClearing(p.handler, &sleeps, func() { p.store.findErr = nil })
	if err := retryingDecision(t, retrying, 1, 100); err != nil {
		t.Fatalf("expected the retry to succeed, got %v", err)
	}

	if got := publicationsOf(p, "candle-1"); got != 1 {
		t.Fatalf("expected exactly one publication, got %d", got)
	}
	got := decisionDigest(t, p.publisher.last(t))
	if want := referenceDigest(t, reference, 1, 100); got != want {
		t.Fatalf("expected the decision to match an uninterrupted run\ngot:  %s\nwant: %s", got, want)
	}
}

func TestRetryAfterTransientResyncFailureRestoresSeriesBeforeDeciding(t *testing.T) {
	p := newPipeline(t)
	reference := newReversion(t)
	var sleeps []time.Duration

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	referenceDigest(t, reference, 1, 100)
	p.store.saveDecisionErr = errBoom
	if err := p.decide(t, 2, 90); !errors.Is(err, errBoom) {
		t.Fatalf("expected the permanent failure to surface, got %v", err)
	}

	p.store.loadStateErr = transientFailure("load state")
	retrying := retryClearing(p.handler, &sleeps, func() { p.store.loadStateErr = nil })
	if err := retryingDecision(t, retrying, 3, 95); err != nil {
		t.Fatalf("expected the retry to succeed, got %v", err)
	}

	got := decisionDigest(t, p.publisher.last(t))
	if want := referenceDigest(t, reference, 3, 95); got != want {
		t.Fatalf("expected the series to be restored from the store before deciding\ngot:  %s\nwant: %s", got, want)
	}
}

func TestRetryAfterTransientObservationFailureRecordsObservationOnce(t *testing.T) {
	p := newPipeline(t)
	reference := newReversion(t)
	var sleeps []time.Duration

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	referenceDigest(t, reference, 1, 100)

	p.store.saveObservationErr = transientFailure("save observation")
	env, payload := candleOf(2, 90)
	if err := newRetrying(p.stale, &sleeps).HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("expected the retry to succeed, got %v", err)
	}
	reference.Observe(payload)

	if len(p.store.observations) != 1 {
		t.Fatalf("expected exactly one stored observation, got %d", len(p.store.observations))
	}
	if err := p.decide(t, 3, 95); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := decisionDigest(t, p.publisher.last(t))
	if want := referenceDigest(t, reference, 3, 95); got != want {
		t.Fatalf("expected the observed candle to be part of the window exactly once\ngot:  %s\nwant: %s", got, want)
	}
}

func TestRetryAfterPublishFailureDoesNotRepeatPermanentProduceError(t *testing.T) {
	p := newPipeline(t)
	var sleeps []time.Duration
	p.publisher.err = errBoom

	err := retryingDecision(t, newRetrying(p.handler, &sleeps), 1, 100)

	if !errors.Is(err, errBoom) {
		t.Fatalf("expected the produce error to be returned, got %v", err)
	}
	if len(sleeps) != 0 {
		t.Fatalf("expected no retry for a permanent produce error, got %d sleeps", len(sleeps))
	}
}

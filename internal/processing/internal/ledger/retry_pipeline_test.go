package ledger_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
)

func transientFailure(operation string) error {
	return fmt.Errorf("postgres: %s: %w: %w", operation, ledger.ErrUnavailable, errors.New("connection refused"))
}

func retryClearing(next candleHandler, sleeps *[]time.Duration, clearFn func()) *ledger.RetryingHandler {
	return ledger.NewRetryingHandlerForTest(next, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
		func(_ context.Context, d time.Duration) error {
			clearFn()

			*sleeps = append(*sleeps, d)

			return nil
		})
}

func retryingDecision(t *testing.T, retrying *ledger.RetryingHandler, n int, price float64) error {
	t.Helper()

	cc := candleOf(n, price)

	return retrying.HandleCandle(context.Background(), cc)
}

func publicationsOf(p *pipeline, sourceEventID string) int {
	count := 0

	for i := range p.publisher.events {
		if p.publisher.events[i].CausationID() == sourceEventID {
			count++
		}
	}

	return count
}

func TestRetryAfterTransientSaveFailurePublishesOnceAndMatchesUninterruptedRun(t *testing.T) {
	t.Parallel()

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
	t.Parallel()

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
	t.Parallel()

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
	t.Parallel()

	p := newPipeline(t)
	reference := newReversion(t)

	var sleeps []time.Duration

	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	referenceDigest(t, reference, 1, 100)

	p.store.saveObservationErr = transientFailure("save observation")

	cc := candleOf(2, 90)
	if err := newRetrying(p.stale, &sleeps).HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("expected the retry to succeed, got %v", err)
	}

	reference.Observe(cc.Candle())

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
	t.Parallel()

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

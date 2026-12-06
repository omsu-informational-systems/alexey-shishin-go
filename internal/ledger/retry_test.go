package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type scriptedHandler struct {
	errs     []error
	calls    int
	lastEnv  events.Envelope
	lastBody events.CandleClosedPayload
}

func (h *scriptedHandler) HandleCandle(_ context.Context, env events.Envelope, payload events.CandleClosedPayload) error {
	h.lastEnv, h.lastBody = env, payload
	var err error
	if h.calls < len(h.errs) {
		err = h.errs[h.calls]
	}
	h.calls++
	return err
}

func newRetrying(next candleHandler, sleeps *[]time.Duration) *RetryingHandler {
	return &RetryingHandler{
		Next:   next,
		Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
		sleep: func(_ context.Context, d time.Duration) error {
			*sleeps = append(*sleeps, d)
			return nil
		},
	}
}

func TestRetryingHandlerRepeatsSameMessageUntilStoreRecovers(t *testing.T) {
	unavailable := fmt.Errorf("strategy: journal prior: %w", fmt.Errorf("%w: connection refused", ErrUnavailable))
	next := &scriptedHandler{errs: []error{unavailable, unavailable, unavailable}}
	var sleeps []time.Duration
	env, payload := candleOf(5, 100)

	if err := newRetrying(next, &sleeps).HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if next.calls != 4 {
		t.Fatalf("expected 4 attempts, got %d", next.calls)
	}
	if next.lastEnv.EventID != "candle-5" || next.lastBody.SequenceNumber != 5 {
		t.Fatalf("expected the same message on every attempt, got %q / %d", next.lastEnv.EventID, next.lastBody.SequenceNumber)
	}
	if len(sleeps) != 3 || sleeps[0] != 200*time.Millisecond || sleeps[1] != 400*time.Millisecond || sleeps[2] != 800*time.Millisecond {
		t.Fatalf("expected growing backoff 200ms/400ms/800ms, got %v", sleeps)
	}
}

func TestRetryingHandlerReturnsPermanentErrorWithoutRetry(t *testing.T) {
	permanent := errors.New("constraint violation")
	next := &scriptedHandler{errs: []error{permanent}}
	var sleeps []time.Duration
	env, payload := candleOf(1, 100)

	err := newRetrying(next, &sleeps).HandleCandle(context.Background(), env, payload)

	if !errors.Is(err, permanent) {
		t.Fatalf("expected the permanent error, got %v", err)
	}
	if next.calls != 1 || len(sleeps) != 0 {
		t.Fatalf("expected one attempt and no sleep, got %d attempts and %d sleeps", next.calls, len(sleeps))
	}
}

func TestRetryingHandlerReturnsNilWithoutSleepOnSuccess(t *testing.T) {
	next := &scriptedHandler{}
	var sleeps []time.Duration
	env, payload := candleOf(1, 100)

	if err := newRetrying(next, &sleeps).HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.calls != 1 || len(sleeps) != 0 {
		t.Fatalf("expected one attempt and no sleep, got %d attempts and %d sleeps", next.calls, len(sleeps))
	}
}

func TestRetryingHandlerStopsWhenContextIsCancelled(t *testing.T) {
	next := &scriptedHandler{errs: []error{ErrUnavailable, ErrUnavailable, ErrUnavailable}}
	ctx, cancel := context.WithCancel(context.Background())
	handler := &RetryingHandler{
		Next:   next,
		Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
		sleep: func(ctx context.Context, _ time.Duration) error {
			cancel()
			return ctx.Err()
		},
	}
	env, payload := candleOf(1, 100)

	err := handler.HandleCandle(ctx, env, payload)

	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expected the unavailable error to be returned on cancellation, got %v", err)
	}
	if next.calls != 1 {
		t.Fatalf("expected no further attempts after cancellation, got %d", next.calls)
	}
}

func TestRetryingHandlerUsesRealSleepWhenNoHookIsSet(t *testing.T) {
	next := &scriptedHandler{errs: []error{ErrUnavailable}}
	handler := &RetryingHandler{Next: next, Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	env, payload := candleOf(1, 100)

	err := handler.HandleCandle(ctx, env, payload)

	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expected the unavailable error once the context expired, got %v", err)
	}
	if next.calls != 1 {
		t.Fatalf("expected one attempt before the real sleep was interrupted, got %d", next.calls)
	}
}

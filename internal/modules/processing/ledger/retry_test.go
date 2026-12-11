package ledger_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
)

type scriptedHandler struct {
	errs             []error
	calls            int
	lastCandleClosed market.CandleClosed
}

func (h *scriptedHandler) HandleCandle(_ context.Context, cc market.CandleClosed) error {
	h.lastCandleClosed = cc

	var err error
	if h.calls < len(h.errs) {
		err = h.errs[h.calls]
	}

	h.calls++

	return err
}

func newRetrying(next candleHandler, sleeps *[]time.Duration) *ledger.RetryingHandler {
	return ledger.NewRetryingHandlerForTest(next, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
		func(_ context.Context, d time.Duration) error {
			*sleeps = append(*sleeps, d)

			return nil
		})
}

func TestRetryingHandlerRepeatsSameMessageUntilStoreRecovers(t *testing.T) {
	t.Parallel()

	unavailable := fmt.Errorf("strategy: journal prior: %w", fmt.Errorf("%w: connection refused", ledger.ErrUnavailable))
	next := &scriptedHandler{errs: []error{unavailable, unavailable, unavailable}}

	var sleeps []time.Duration

	cc := candleOf(5, 100)

	if err := newRetrying(next, &sleeps).HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if next.calls != 4 {
		t.Fatalf("expected 4 attempts, got %d", next.calls)
	}

	if next.lastCandleClosed.EventID() != "candle-5" || next.lastCandleClosed.Candle().SequenceNumber() != 5 {
		t.Fatalf("expected the same message on every attempt, got %q / %d", next.lastCandleClosed.EventID(), next.lastCandleClosed.Candle().SequenceNumber())
	}

	if len(sleeps) != 3 || sleeps[0] != 200*time.Millisecond || sleeps[1] != 400*time.Millisecond || sleeps[2] != 800*time.Millisecond {
		t.Fatalf("expected growing backoff 200ms/400ms/800ms, got %v", sleeps)
	}
}

func TestRetryingHandlerReturnsPermanentErrorWithoutRetry(t *testing.T) {
	t.Parallel()

	permanent := errors.New("constraint violation")
	next := &scriptedHandler{errs: []error{permanent}}

	var sleeps []time.Duration

	cc := candleOf(1, 100)

	err := newRetrying(next, &sleeps).HandleCandle(context.Background(), cc)

	if !errors.Is(err, permanent) {
		t.Fatalf("expected the permanent error, got %v", err)
	}

	if next.calls != 1 || len(sleeps) != 0 {
		t.Fatalf("expected one attempt and no sleep, got %d attempts and %d sleeps", next.calls, len(sleeps))
	}
}

func TestRetryingHandlerReturnsNilWithoutSleepOnSuccess(t *testing.T) {
	t.Parallel()

	next := &scriptedHandler{}

	var sleeps []time.Duration

	cc := candleOf(1, 100)

	if err := newRetrying(next, &sleeps).HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if next.calls != 1 || len(sleeps) != 0 {
		t.Fatalf("expected one attempt and no sleep, got %d attempts and %d sleeps", next.calls, len(sleeps))
	}
}

func TestRetryingHandlerStopsWhenContextIsCancelled(t *testing.T) {
	t.Parallel()

	next := &scriptedHandler{errs: []error{ledger.ErrUnavailable, ledger.ErrUnavailable, ledger.ErrUnavailable}}
	ctx, cancel := context.WithCancel(context.Background())
	handler := ledger.NewRetryingHandlerForTest(next, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
		func(ctx context.Context, _ time.Duration) error {
			cancel()

			return ctx.Err()
		})
	cc := candleOf(1, 100)

	err := handler.HandleCandle(ctx, cc)

	if !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("expected the unavailable error to be returned on cancellation, got %v", err)
	}

	if next.calls != 1 {
		t.Fatalf("expected no further attempts after cancellation, got %d", next.calls)
	}
}

func TestRetryingHandlerUsesRealSleepWhenNoHookIsSet(t *testing.T) {
	t.Parallel()

	next := &scriptedHandler{errs: []error{ledger.ErrUnavailable}}
	handler := &ledger.RetryingHandler{Next: next, Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	cc := candleOf(1, 100)

	err := handler.HandleCandle(ctx, cc)

	if !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("expected the unavailable error once the context expired, got %v", err)
	}

	if next.calls != 1 {
		t.Fatalf("expected one attempt before the real sleep was interrupted, got %d", next.calls)
	}
}

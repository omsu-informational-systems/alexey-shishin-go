package strategy_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

func TestFreshnessGuardRoutesCandleByAge(t *testing.T) {
	t.Parallel()

	const maxAge = 20 * time.Second

	cases := []struct {
		name   string
		maxAge time.Duration
		age    time.Duration
		fresh  bool
	}{
		{"fresh", maxAge, 10 * time.Second, true},
		{"age equal to max age is fresh", maxAge, maxAge, true},
		{"one millisecond over max age is stale", maxAge, maxAge + time.Millisecond, false},
		{"stale", maxAge, 21 * time.Second, false},
		{"negative age is fresh", maxAge, -5 * time.Second, true},
		{"zero max age passes everything through", 0, 10000 * time.Hour, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cc := strategy.LoadCandleFixtureForTest(t)
			next := &strategy.FakeCandleHandlerForTest{}
			onStale := &strategy.FakeCandleHandlerForTest{}
			g := &strategy.FreshnessGuard{
				Next:    next,
				MaxAge:  tc.maxAge,
				Clock:   strategy.FixedClockForTest(cc.OccurredAt().Add(tc.age)),
				OnStale: onStale,
			}

			if err := g.HandleCandle(context.Background(), cc); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			wantNext, wantStale := 1, 0
			if !tc.fresh {
				wantNext, wantStale = 0, 1
			}

			if next.Calls != wantNext || onStale.Calls != wantStale {
				t.Fatalf("expected Next=%d OnStale=%d, got Next=%d OnStale=%d", wantNext, wantStale, next.Calls, onStale.Calls)
			}

			if !tc.fresh && onStale.LastCandleClosed.EventID() != cc.EventID() {
				t.Fatalf("expected OnStale to receive the stale candle, got %+v", onStale.LastCandleClosed)
			}
		})
	}
}

func TestFreshnessGuardPropagatesOnStaleError(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	failure := errors.New("storage down")
	next := &strategy.FakeCandleHandlerForTest{}
	onStale := &strategy.FakeCandleHandlerForTest{Err: failure}
	g := &strategy.FreshnessGuard{
		Next:    next,
		MaxAge:  20 * time.Second,
		Clock:   strategy.FixedClockForTest(cc.OccurredAt().Add(21 * time.Second)),
		OnStale: onStale,
	}

	err := g.HandleCandle(context.Background(), cc)
	if !errors.Is(err, failure) {
		t.Fatalf("expected OnStale error to propagate, got %v", err)
	}

	if next.Calls != 0 {
		t.Fatalf("expected Next not called for a stale candle, got %d calls", next.Calls)
	}
}

func TestFreshnessGuardWithoutOnStaleLogsSkippedStaleCandle(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}

	var buf bytes.Buffer

	g := &strategy.FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  strategy.FixedClockForTest(cc.OccurredAt().Add(21 * time.Second)),
		Logger: slog.New(slog.NewTextHandler(&buf, nil)),
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if next.Calls != 0 {
		t.Fatalf("expected Next not called for a stale candle, got %d calls", next.Calls)
	}

	out := buf.String()
	if !strings.Contains(out, "stale candle, recommendation skipped") {
		t.Fatalf("expected skip message, got %q", out)
	}

	for _, field := range []string{"eventId", "correlationId", "runId", "ticker", "sequenceNumber", "candleAgeMs", "maxCandleAgeMs"} {
		if !strings.Contains(out, field) {
			t.Fatalf("expected log to contain %q, got %q", field, out)
		}
	}
}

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

func TestFreshnessGuardPassesFreshCandleToNext(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}
	g := &strategy.FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  strategy.FixedClockForTest(cc.OccurredAt().Add(10 * time.Second)),
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if next.Calls != 1 {
		t.Fatalf("expected Next called once, got %d", next.Calls)
	}
}

func TestFreshnessGuardSkipsStaleCandle(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}
	g := &strategy.FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  strategy.FixedClockForTest(cc.OccurredAt().Add(21 * time.Second)),
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("expected nil error for stale candle, got %v", err)
	}

	if next.Calls != 0 {
		t.Fatalf("expected Next not called, got %d calls", next.Calls)
	}
}

func TestFreshnessGuardAgeEqualToMaxAgeIsFresh(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}
	g := &strategy.FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  strategy.FixedClockForTest(cc.OccurredAt().Add(20 * time.Second)),
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if next.Calls != 1 {
		t.Fatalf("expected boundary age to be fresh, Next called %d times", next.Calls)
	}
}

func TestFreshnessGuardAgeOneMillisecondOverMaxAgeIsStale(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}
	g := &strategy.FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  strategy.FixedClockForTest(cc.OccurredAt().Add(20*time.Second + time.Millisecond)),
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if next.Calls != 0 {
		t.Fatalf("expected age just over max to be stale, Next called %d times", next.Calls)
	}
}

func TestFreshnessGuardNegativeAgeIsFresh(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}
	g := &strategy.FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  strategy.FixedClockForTest(cc.OccurredAt().Add(-5 * time.Second)),
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if next.Calls != 1 {
		t.Fatalf("expected negative age to be fresh, Next called %d times", next.Calls)
	}
}

func TestFreshnessGuardZeroMaxAgeIsPassThrough(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}
	g := &strategy.FreshnessGuard{
		Next:   next,
		MaxAge: 0,
		Clock:  strategy.FixedClockForTest(cc.OccurredAt().Add(10000 * time.Hour)),
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if next.Calls != 1 {
		t.Fatalf("expected MaxAge 0 to always pass through, Next called %d times", next.Calls)
	}
}

func TestFreshnessGuardCallsOnStaleForStaleCandle(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}
	observer := &strategy.FakeCandleHandlerForTest{}
	g := &strategy.FreshnessGuard{
		Next:    next,
		MaxAge:  20 * time.Second,
		Clock:   strategy.FixedClockForTest(cc.OccurredAt().Add(21 * time.Second)),
		OnStale: observer,
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if observer.Calls != 1 {
		t.Fatalf("expected OnStale called once for a stale candle, got %d", observer.Calls)
	}

	if observer.LastCandleClosed.Candle().RunID() != cc.Candle().RunID() {
		t.Fatalf("expected OnStale to receive the stale payload, got %+v", observer.LastCandleClosed)
	}

	if observer.LastCandleClosed.EventID() != cc.EventID() {
		t.Fatalf("expected OnStale to receive the stale envelope, got %+v", observer.LastCandleClosed)
	}

	if next.Calls != 0 {
		t.Fatalf("expected Next not called for a stale candle, got %d calls", next.Calls)
	}
}

func TestFreshnessGuardDoesNotCallOnStaleForFreshCandle(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}
	observer := &strategy.FakeCandleHandlerForTest{}
	g := &strategy.FreshnessGuard{
		Next:    next,
		MaxAge:  20 * time.Second,
		Clock:   strategy.FixedClockForTest(cc.OccurredAt().Add(10 * time.Second)),
		OnStale: observer,
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if observer.Calls != 0 {
		t.Fatalf("expected OnStale not called for a fresh candle, got %d", observer.Calls)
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

func TestFreshnessGuardWithNilOnStaleBehavesAsBefore(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}
	g := &strategy.FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  strategy.FixedClockForTest(cc.OccurredAt().Add(21 * time.Second)),
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if next.Calls != 0 {
		t.Fatalf("expected Next not called for a stale candle, got %d calls", next.Calls)
	}
}

func TestFreshnessGuardStaleLogContainsKeyFieldsAndNoSecretKey(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	next := &strategy.FakeCandleHandlerForTest{}

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	g := &strategy.FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  strategy.FixedClockForTest(cc.OccurredAt().Add(21 * time.Second)),
		Logger: logger,
	}

	if err := g.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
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

	if strings.Contains(out, strategy.TestIdentityForTest().SecretKey()) {
		t.Fatalf("log output leaked secretKey: %s", out)
	}
}

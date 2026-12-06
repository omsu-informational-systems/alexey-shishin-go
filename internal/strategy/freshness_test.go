package strategy

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type fakeCandleHandler struct {
	calls       int
	lastEnv     events.Envelope
	lastPayload events.CandleClosedPayload
	err         error
}

func (f *fakeCandleHandler) HandleCandle(_ context.Context, env events.Envelope, payload events.CandleClosedPayload) error {
	f.calls++
	f.lastEnv = env
	f.lastPayload = payload
	return f.err
}

func TestFreshnessGuardPassesFreshCandleToNext(t *testing.T) {
	env, payload := loadCandleFixture(t)
	next := &fakeCandleHandler{}
	g := &FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  fixedClock(env.OccurredAt.Add(10 * time.Second)),
	}

	if err := g.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.calls != 1 {
		t.Fatalf("expected Next called once, got %d", next.calls)
	}
}

func TestFreshnessGuardSkipsStaleCandle(t *testing.T) {
	env, payload := loadCandleFixture(t)
	next := &fakeCandleHandler{}
	g := &FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  fixedClock(env.OccurredAt.Add(21 * time.Second)),
	}

	if err := g.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("expected nil error for stale candle, got %v", err)
	}
	if next.calls != 0 {
		t.Fatalf("expected Next not called, got %d calls", next.calls)
	}
}

func TestFreshnessGuardAgeEqualToMaxAgeIsFresh(t *testing.T) {
	env, payload := loadCandleFixture(t)
	next := &fakeCandleHandler{}
	g := &FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  fixedClock(env.OccurredAt.Add(20 * time.Second)),
	}

	if err := g.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.calls != 1 {
		t.Fatalf("expected boundary age to be fresh, Next called %d times", next.calls)
	}
}

func TestFreshnessGuardAgeOneMillisecondOverMaxAgeIsStale(t *testing.T) {
	env, payload := loadCandleFixture(t)
	next := &fakeCandleHandler{}
	g := &FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  fixedClock(env.OccurredAt.Add(20*time.Second + time.Millisecond)),
	}

	if err := g.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.calls != 0 {
		t.Fatalf("expected age just over max to be stale, Next called %d times", next.calls)
	}
}

func TestFreshnessGuardNegativeAgeIsFresh(t *testing.T) {
	env, payload := loadCandleFixture(t)
	next := &fakeCandleHandler{}
	g := &FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  fixedClock(env.OccurredAt.Add(-5 * time.Second)),
	}

	if err := g.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.calls != 1 {
		t.Fatalf("expected negative age to be fresh, Next called %d times", next.calls)
	}
}

func TestFreshnessGuardZeroMaxAgeIsPassThrough(t *testing.T) {
	env, payload := loadCandleFixture(t)
	next := &fakeCandleHandler{}
	g := &FreshnessGuard{
		Next:   next,
		MaxAge: 0,
		Clock:  fixedClock(env.OccurredAt.Add(10000 * time.Hour)),
	}

	if err := g.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.calls != 1 {
		t.Fatalf("expected MaxAge 0 to always pass through, Next called %d times", next.calls)
	}
}

func TestFreshnessGuardCallsOnStaleForStaleCandle(t *testing.T) {
	env, payload := loadCandleFixture(t)
	next := &fakeCandleHandler{}
	observer := &fakeCandleHandler{}
	g := &FreshnessGuard{
		Next:    next,
		MaxAge:  20 * time.Second,
		Clock:   fixedClock(env.OccurredAt.Add(21 * time.Second)),
		OnStale: observer,
	}

	if err := g.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if observer.calls != 1 {
		t.Fatalf("expected OnStale called once for a stale candle, got %d", observer.calls)
	}
	if observer.lastPayload.RunID != payload.RunID {
		t.Fatalf("expected OnStale to receive the stale payload, got %+v", observer.lastPayload)
	}
	if observer.lastEnv.EventID != env.EventID {
		t.Fatalf("expected OnStale to receive the stale envelope, got %+v", observer.lastEnv)
	}
	if next.calls != 0 {
		t.Fatalf("expected Next not called for a stale candle, got %d calls", next.calls)
	}
}

func TestFreshnessGuardDoesNotCallOnStaleForFreshCandle(t *testing.T) {
	env, payload := loadCandleFixture(t)
	next := &fakeCandleHandler{}
	observer := &fakeCandleHandler{}
	g := &FreshnessGuard{
		Next:    next,
		MaxAge:  20 * time.Second,
		Clock:   fixedClock(env.OccurredAt.Add(10 * time.Second)),
		OnStale: observer,
	}

	if err := g.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if observer.calls != 0 {
		t.Fatalf("expected OnStale not called for a fresh candle, got %d", observer.calls)
	}
}

func TestFreshnessGuardPropagatesOnStaleError(t *testing.T) {
	env, payload := loadCandleFixture(t)
	failure := errors.New("storage down")
	next := &fakeCandleHandler{}
	onStale := &fakeCandleHandler{err: failure}
	g := &FreshnessGuard{
		Next:    next,
		MaxAge:  20 * time.Second,
		Clock:   fixedClock(env.OccurredAt.Add(21 * time.Second)),
		OnStale: onStale,
	}

	err := g.HandleCandle(context.Background(), env, payload)
	if !errors.Is(err, failure) {
		t.Fatalf("expected OnStale error to propagate, got %v", err)
	}
	if next.calls != 0 {
		t.Fatalf("expected Next not called for a stale candle, got %d calls", next.calls)
	}
}

func TestFreshnessGuardWithNilOnStaleBehavesAsBefore(t *testing.T) {
	env, payload := loadCandleFixture(t)
	next := &fakeCandleHandler{}
	g := &FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  fixedClock(env.OccurredAt.Add(21 * time.Second)),
	}

	if err := g.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.calls != 0 {
		t.Fatalf("expected Next not called for a stale candle, got %d calls", next.calls)
	}
}

func TestFreshnessGuardStaleLogContainsKeyFieldsAndNoSecretKey(t *testing.T) {
	env, payload := loadCandleFixture(t)
	next := &fakeCandleHandler{}
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	g := &FreshnessGuard{
		Next:   next,
		MaxAge: 20 * time.Second,
		Clock:  fixedClock(env.OccurredAt.Add(21 * time.Second)),
		Logger: logger,
	}

	if err := g.HandleCandle(context.Background(), env, payload); err != nil {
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
	if strings.Contains(out, testIdentity().SecretKey) {
		t.Fatalf("log output leaked secretKey: %s", out)
	}
}

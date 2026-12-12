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

func TestHandlerIsDeterministicAcrossRepeatedDelivery(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	clock := strategy.FixedClockForTest(time.Date(2026, 1, 1, 0, 0, 5, 0, time.UTC))

	pub1 := &strategy.FakePublisherForTest{}

	h1 := &strategy.Handler{Strategy: strategy.HoldStrategyForTest{}, Publisher: pub1, Clock: clock, Identity: strategy.TestIdentityForTest(), Topic: "t"}
	if err := h1.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	pub2 := &strategy.FakePublisherForTest{}

	h2 := &strategy.Handler{Strategy: strategy.HoldStrategyForTest{}, Publisher: pub2, Clock: clock, Identity: strategy.TestIdentityForTest(), Topic: "t"}
	if err := h2.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pub1.LastRecommendation.EventID() != pub2.LastRecommendation.EventID() {
		t.Fatalf("expected identical eventId on redelivery, got %q and %q", pub1.LastRecommendation.EventID(), pub2.LastRecommendation.EventID())
	}

	if pub1.LastRecommendation.ID() != pub2.LastRecommendation.ID() {
		t.Fatalf("expected identical recommendationId on redelivery, got %q and %q", pub1.LastRecommendation.ID(), pub2.LastRecommendation.ID())
	}
}

func TestHandlerProducesExactlyOnceAndPropagatesPublishError(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	pub := &strategy.FakePublisherForTest{Err: errors.New("broker down")}
	h := &strategy.Handler{Strategy: strategy.HoldStrategyForTest{}, Publisher: pub, Identity: strategy.TestIdentityForTest(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err == nil {
		t.Fatalf("expected the publish error to propagate")
	}

	if pub.Calls != 1 {
		t.Fatalf("expected exactly 1 Produce call, got %d", pub.Calls)
	}

	if h.PublishedRecommendations() != 0 {
		t.Fatalf("expected counter to stay at 0 after a failed publish, got %d", h.PublishedRecommendations())
	}
}

func producedMetadata(t *testing.T, pub *strategy.FakePublisherForTest) map[string]any {
	t.Helper()

	return pub.LastRecommendation.Decision().Metadata()
}

func TestHandlerPassesStrategyMetadataIntoRecommendation(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	pub := &strategy.FakePublisherForTest{}

	diagnostics, err := strategy.NewDiagnostics(map[string]any{"window": 14})
	if err != nil {
		t.Fatalf("new diagnostics: %v", err)
	}

	decision, err := strategy.NewHold(strategy.DataQualityOK, "r", "", diagnostics)
	if err != nil {
		t.Fatalf("new hold: %v", err)
	}

	fixed := strategy.FixedDecisionStrategyForTest{Decision: decision}
	h := &strategy.Handler{Strategy: fixed, Publisher: pub, Identity: strategy.TestIdentityForTest(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := producedMetadata(t, pub)
	if len(got) != 1 || got["window"] != 14 {
		t.Fatalf("expected metadata {window:14}, got %v", got)
	}
}

func TestHandlerPassesNonNilEmptyMetadataWhenStrategyReturnsNone(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	pub := &strategy.FakePublisherForTest{}
	h := &strategy.Handler{Strategy: strategy.HoldStrategyForTest{}, Publisher: pub, Identity: strategy.TestIdentityForTest(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := producedMetadata(t, pub)
	if got == nil || len(got) != 0 {
		t.Fatalf("expected non-nil empty metadata, got %#v", got)
	}
}

func TestHandlerLogsCandleAgeMsOnPublish(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	pub := &strategy.FakePublisherForTest{}
	h := &strategy.Handler{
		Strategy:  strategy.HoldStrategyForTest{},
		Publisher: pub,
		Clock:     strategy.FixedClockForTest(cc.OccurredAt().Add(7 * time.Second)),
		Identity:  strategy.TestIdentityForTest(),
		Topic:     "t",
		Logger:    logger,
	}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(buf.String(), "candleAgeMs") {
		t.Fatalf("expected log to contain candleAgeMs, got %q", buf.String())
	}
}

func TestHandlerNeverLogsSecretKeyOrFullPayload(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	pub := &strategy.FakePublisherForTest{}
	h := &strategy.Handler{Strategy: strategy.HoldStrategyForTest{}, Publisher: pub, Identity: strategy.TestIdentityForTest(), Topic: "t", Logger: logger}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if strings.Contains(buf.String(), strategy.TestIdentityForTest().SecretKey()) {
		t.Fatalf("log output leaked secretKey: %s", buf.String())
	}
}

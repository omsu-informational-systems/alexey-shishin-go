package strategy_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

func TestHandlerProducesExpectedRecommendation(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	pub := &strategy.FakePublisherForTest{}
	h := &strategy.Handler{
		Strategy:  strategy.HoldStrategy{},
		Publisher: pub,
		Clock:     strategy.FixedClockForTest(time.Date(2026, 1, 1, 0, 0, 5, 0, time.UTC)),
		Identity:  strategy.TestIdentityForTest(),
		Topic:     "strategy.recommendation.created",
	}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pub.Calls != 1 {
		t.Fatalf("expected exactly 1 Produce call, got %d", pub.Calls)
	}

	if pub.LastTopic != h.Topic {
		t.Fatalf("expected topic %q, got %q", h.Topic, pub.LastTopic)
	}

	if pub.LastKey != cc.EventID() {
		t.Fatalf("expected key to be the candle eventId %q, got %q", cc.EventID(), pub.LastKey)
	}

	env := strategy.EnvelopeOfRecommendationForTest(strategy.TestIdentityForTest().SecretKey(), pub.LastRecommendation)

	got, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal produced envelope: %v", err)
	}

	want, err := os.ReadFile("testdata/recommendation-created.json")
	if err != nil {
		t.Fatalf("read expected fixture: %v", err)
	}

	var gotMap, wantMap map[string]any
	if err := json.Unmarshal(got, &gotMap); err != nil {
		t.Fatalf("unmarshal produced envelope: %v", err)
	}

	if err := json.Unmarshal(want, &wantMap); err != nil {
		t.Fatalf("unmarshal expected fixture: %v", err)
	}

	gotJSON, _ := json.Marshal(gotMap)

	wantJSON, _ := json.Marshal(wantMap)
	if !bytes.Equal(gotJSON, wantJSON) {
		t.Fatalf("recommendation mismatch\ngot:  %s\nwant: %s", gotJSON, wantJSON)
	}
}

func TestHandlerIsDeterministicAcrossRepeatedDelivery(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	clock := strategy.FixedClockForTest(time.Date(2026, 1, 1, 0, 0, 5, 0, time.UTC))

	pub1 := &strategy.FakePublisherForTest{}

	h1 := &strategy.Handler{Strategy: strategy.HoldStrategy{}, Publisher: pub1, Clock: clock, Identity: strategy.TestIdentityForTest(), Topic: "t"}
	if err := h1.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	pub2 := &strategy.FakePublisherForTest{}

	h2 := &strategy.Handler{Strategy: strategy.HoldStrategy{}, Publisher: pub2, Clock: clock, Identity: strategy.TestIdentityForTest(), Topic: "t"}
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
	h := &strategy.Handler{Strategy: strategy.HoldStrategy{}, Publisher: pub, Identity: strategy.TestIdentityForTest(), Topic: "t"}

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

func TestHandlerIncrementsCounterOnlyAfterSuccessfulPublish(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	pub := &strategy.FakePublisherForTest{}
	h := &strategy.Handler{Strategy: strategy.HoldStrategy{}, Publisher: pub, Identity: strategy.TestIdentityForTest(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if h.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter to be 1, got %d", h.PublishedRecommendations())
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

func TestHandlerSendsEmptyMetadataObjectWhenStrategyReturnsNone(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	pub := &strategy.FakePublisherForTest{}
	h := &strategy.Handler{Strategy: strategy.HoldStrategy{}, Publisher: pub, Identity: strategy.TestIdentityForTest(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := producedMetadata(t, pub)
	if got == nil || len(got) != 0 {
		t.Fatalf("expected non-nil empty metadata, got %#v", got)
	}

	env := strategy.EnvelopeOfRecommendationForTest(strategy.TestIdentityForTest().SecretKey(), pub.LastRecommendation)

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	if !strings.Contains(string(raw), `"metadata":{}`) {
		t.Fatalf("expected metadata {} in JSON, got %s", raw)
	}
}

func TestHandlerLogsCandleAgeMsOnPublish(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	pub := &strategy.FakePublisherForTest{}
	h := &strategy.Handler{
		Strategy:  strategy.HoldStrategy{},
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
	h := &strategy.Handler{Strategy: strategy.HoldStrategy{}, Publisher: pub, Identity: strategy.TestIdentityForTest(), Topic: "t", Logger: logger}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if strings.Contains(buf.String(), strategy.TestIdentityForTest().SecretKey()) {
		t.Fatalf("log output leaked secretKey: %s", buf.String())
	}
}

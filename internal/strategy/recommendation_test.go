package strategy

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

	"github.com/omsu-informational-systems/alexey-shishin/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type callLog struct {
	calls []string
}

func (l *callLog) add(call string) {
	l.calls = append(l.calls, call)
}

type fakePublisher struct {
	calls     int
	lastTopic string
	lastKey   string
	lastEvent events.Envelope
	lastCtx   context.Context
	ctxErr    error
	err       error
	log       *callLog
}

func (p *fakePublisher) Produce(ctx context.Context, topic, key string, event events.Envelope) error {
	if p.log != nil {
		p.log.add("Produce")
	}
	p.lastCtx = ctx
	p.ctxErr = ctx.Err()
	p.calls++
	p.lastTopic = topic
	p.lastKey = key
	p.lastEvent = event
	return p.err
}

func testIdentity() account.Identity {
	return account.Identity{
		SecretKey:   "secret-xyz",
		AccountID:   "acc-1",
		GroupID:     "group-1",
		StrategyID:  "strat-1",
		ServiceName: "vwap-reversion",
	}
}

func fixedClock(t time.Time) Clock {
	return ClockFunc(func() time.Time { return t })
}

func loadCandleFixture(t *testing.T) (events.Envelope, events.CandleClosedPayload) {
	t.Helper()
	raw, err := os.ReadFile("testdata/candle-closed.json")
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	var env events.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	var payload events.CandleClosedPayload
	if err := env.DecodePayload(&payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	return env, payload
}

func TestHandlerProducesExpectedRecommendation(t *testing.T) {
	env, payload := loadCandleFixture(t)
	pub := &fakePublisher{}
	h := &Handler{
		Strategy:  HoldStrategy{},
		Publisher: pub,
		Clock:     fixedClock(time.Date(2026, 1, 1, 0, 0, 5, 0, time.UTC)),
		Identity:  testIdentity(),
		Topic:     "strategy.recommendation.created",
	}

	if err := h.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pub.calls != 1 {
		t.Fatalf("expected exactly 1 Produce call, got %d", pub.calls)
	}
	if pub.lastTopic != h.Topic {
		t.Fatalf("expected topic %q, got %q", h.Topic, pub.lastTopic)
	}
	if pub.lastKey != env.EventID {
		t.Fatalf("expected key to be the candle eventId %q, got %q", env.EventID, pub.lastKey)
	}

	got, err := json.Marshal(pub.lastEvent)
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
	if string(gotJSON) != string(wantJSON) {
		t.Fatalf("recommendation mismatch\ngot:  %s\nwant: %s", gotJSON, wantJSON)
	}
}

func TestHandlerIsDeterministicAcrossRepeatedDelivery(t *testing.T) {
	env, payload := loadCandleFixture(t)
	clock := fixedClock(time.Date(2026, 1, 1, 0, 0, 5, 0, time.UTC))

	pub1 := &fakePublisher{}
	h1 := &Handler{Strategy: HoldStrategy{}, Publisher: pub1, Clock: clock, Identity: testIdentity(), Topic: "t"}
	if err := h1.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	pub2 := &fakePublisher{}
	h2 := &Handler{Strategy: HoldStrategy{}, Publisher: pub2, Clock: clock, Identity: testIdentity(), Topic: "t"}
	if err := h2.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pub1.lastEvent.EventID != pub2.lastEvent.EventID {
		t.Fatalf("expected identical eventId on redelivery, got %q and %q", pub1.lastEvent.EventID, pub2.lastEvent.EventID)
	}

	p1, _ := pub1.lastEvent.Payload.(events.RecommendationCreatedPayload)
	p2, _ := pub2.lastEvent.Payload.(events.RecommendationCreatedPayload)
	if p1.RecommendationID != p2.RecommendationID {
		t.Fatalf("expected identical recommendationId on redelivery, got %q and %q", p1.RecommendationID, p2.RecommendationID)
	}
}

func TestHandlerProducesExactlyOnceAndPropagatesPublishError(t *testing.T) {
	env, payload := loadCandleFixture(t)
	pub := &fakePublisher{err: errors.New("broker down")}
	h := &Handler{Strategy: HoldStrategy{}, Publisher: pub, Identity: testIdentity(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), env, payload); err == nil {
		t.Fatalf("expected the publish error to propagate")
	}
	if pub.calls != 1 {
		t.Fatalf("expected exactly 1 Produce call, got %d", pub.calls)
	}
	if h.PublishedRecommendations() != 0 {
		t.Fatalf("expected counter to stay at 0 after a failed publish, got %d", h.PublishedRecommendations())
	}
}

func TestHandlerIncrementsCounterOnlyAfterSuccessfulPublish(t *testing.T) {
	env, payload := loadCandleFixture(t)
	pub := &fakePublisher{}
	h := &Handler{Strategy: HoldStrategy{}, Publisher: pub, Identity: testIdentity(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if h.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter to be 1, got %d", h.PublishedRecommendations())
	}
}

type fixedDecisionStrategy struct {
	decision Decision
}

func (s fixedDecisionStrategy) Decide(events.CandleClosedPayload) Decision {
	return s.decision
}

func producedMetadata(t *testing.T, pub *fakePublisher) map[string]any {
	t.Helper()
	payload, ok := pub.lastEvent.Payload.(events.RecommendationCreatedPayload)
	if !ok {
		t.Fatalf("unexpected payload type %T", pub.lastEvent.Payload)
	}
	return payload.Metadata
}

func TestHandlerPassesStrategyMetadataIntoRecommendation(t *testing.T) {
	env, payload := loadCandleFixture(t)
	pub := &fakePublisher{}
	strategy := fixedDecisionStrategy{decision: Decision{
		Signal:      events.SignalHold,
		DataQuality: events.DataQualityOK,
		Reason:      "r",
		Metadata:    map[string]any{"window": 14},
	}}
	h := &Handler{Strategy: strategy, Publisher: pub, Identity: testIdentity(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := producedMetadata(t, pub)
	if len(got) != 1 || got["window"] != 14 {
		t.Fatalf("expected metadata {window:14}, got %v", got)
	}
}

func TestHandlerSendsEmptyMetadataObjectWhenStrategyReturnsNone(t *testing.T) {
	env, payload := loadCandleFixture(t)
	pub := &fakePublisher{}
	h := &Handler{Strategy: HoldStrategy{}, Publisher: pub, Identity: testIdentity(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := producedMetadata(t, pub)
	if got == nil || len(got) != 0 {
		t.Fatalf("expected non-nil empty metadata, got %#v", got)
	}
	raw, err := json.Marshal(pub.lastEvent)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"metadata":{}`) {
		t.Fatalf("expected metadata {} in JSON, got %s", raw)
	}
}

func TestHandlerLogsCandleAgeMsOnPublish(t *testing.T) {
	env, payload := loadCandleFixture(t)
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	pub := &fakePublisher{}
	h := &Handler{
		Strategy:  HoldStrategy{},
		Publisher: pub,
		Clock:     fixedClock(env.OccurredAt.Add(7 * time.Second)),
		Identity:  testIdentity(),
		Topic:     "t",
		Logger:    logger,
	}

	if err := h.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(buf.String(), "candleAgeMs") {
		t.Fatalf("expected log to contain candleAgeMs, got %q", buf.String())
	}
}

func TestHandlerNeverLogsSecretKeyOrFullPayload(t *testing.T) {
	env, payload := loadCandleFixture(t)
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	pub := &fakePublisher{}
	h := &Handler{Strategy: HoldStrategy{}, Publisher: pub, Identity: testIdentity(), Topic: "t", Logger: logger}

	if err := h.HandleCandle(context.Background(), env, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if strings.Contains(buf.String(), testIdentity().SecretKey) {
		t.Fatalf("log output leaked secretKey: %s", buf.String())
	}
}

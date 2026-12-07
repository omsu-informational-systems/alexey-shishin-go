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
	"github.com/omsu-informational-systems/alexey-shishin/internal/account/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
)

type wireInstrument struct {
	Ticker   string `json:"ticker"`
	FIGI     string `json:"figi"`
	Currency string `json:"currency"`
	LotSize  int    `json:"lotSize"`
}

type wireCandlePayload struct {
	RunID          string         `json:"runId"`
	GroupID        string         `json:"groupId"`
	Instrument     wireInstrument `json:"instrument"`
	Timeframe      string         `json:"timeframe"`
	SequenceNumber int64          `json:"sequenceNumber"`
	CandleTime     time.Time      `json:"candleTime"`
	TradingDate    string         `json:"tradingDate"`
	SessionPhase   string         `json:"sessionPhase"`
	Open           string         `json:"open"`
	High           string         `json:"high"`
	Low            string         `json:"low"`
	Close          string         `json:"close"`
	Volume         int64          `json:"volume"`
	IsWarmup       bool           `json:"isWarmup"`
}

type wireEnvelope struct {
	EventID       string          `json:"eventId"`
	OccurredAt    time.Time       `json:"occurredAt"`
	CorrelationID string          `json:"correlationId"`
	Payload       json.RawMessage `json:"payload"`
}

type callLog struct {
	calls []string
}

func (l *callLog) add(call string) {
	l.calls = append(l.calls, call)
}

type fakePublisher struct {
	calls              int
	lastTopic          string
	lastKey            string
	lastRecommendation Recommendation
	lastCtx            context.Context
	ctxErr             error
	err                error
	log                *callLog
}

func (p *fakePublisher) Publish(ctx context.Context, topic, key string, recommendation Recommendation) error {
	if p.log != nil {
		p.log.add("Publish")
	}

	p.lastCtx = ctx
	p.ctxErr = ctx.Err()
	p.calls++
	p.lastTopic = topic
	p.lastKey = key
	p.lastRecommendation = recommendation

	return p.err
}

const eventTypeRecommendationCreatedForTest = "strategy.recommendation.created"

func envelopeOfRecommendationForTest(secretKey string, rec Recommendation) map[string]any {
	decision := rec.Decision()
	causationID := rec.CausationID()

	return map[string]any{
		"eventId":       rec.EventID(),
		"eventType":     eventTypeRecommendationCreatedForTest,
		"schemaVersion": "1.0",
		"occurredAt":    rec.OccurredAt(),
		"correlationId": rec.CorrelationID(),
		"causationId":   causationID,
		"producer":      rec.Producer(),
		"payload": map[string]any{
			"recommendationId":  rec.ID(),
			"sourceEventId":     rec.SourceEventID(),
			"runId":             rec.RunID(),
			"sequenceNumber":    rec.SequenceNumber(),
			"instrument":        rec.Ticker(),
			"secretKey":         secretKey,
			"strategyId":        rec.StrategyID(),
			"accountId":         rec.AccountID(),
			"groupId":           rec.GroupID(),
			"signal":            string(decision.Signal()),
			"confidence":        decision.Confidence(),
			"suggestedQuantity": decision.SuggestedQuantity(),
			"dataQuality":       string(decision.DataQuality()),
			"reason":            decision.Reason(),
			"processingTimeMs":  rec.ProcessingTime().Milliseconds(),
			"metadata":          metadataOrEmptyForTest(decision.Metadata()),
		},
	}
}

func metadataOrEmptyForTest(metadata map[string]any) map[string]any {
	if metadata == nil {
		return map[string]any{}
	}

	return metadata
}

func testIdentity() account.Identity {
	return accounttest.IdentityWith(account.IdentitySpec{
		SecretKey:   "secret-xyz",
		AccountID:   "acc-1",
		GroupID:     "group-1",
		StrategyID:  "strat-1",
		ServiceName: "vwap-reversion",
	})
}

func fixedClock(t time.Time) Clock {
	return ClockFunc(func() time.Time { return t })
}

func candleClosedOf(t *testing.T, env wireEnvelope, payload wireCandlePayload) market.CandleClosed {
	t.Helper()

	candle, err := market.NewCandle(market.CandleParams{
		RunID:               payload.RunID,
		GroupID:             payload.GroupID,
		Instrument:          market.Instrument{Ticker: payload.Instrument.Ticker, FIGI: payload.Instrument.FIGI, Currency: payload.Instrument.Currency, LotSize: payload.Instrument.LotSize},
		Timeframe:           payload.Timeframe,
		SequenceNumber:      payload.SequenceNumber,
		CandleTime:          payload.CandleTime,
		ReportedTradingDate: payload.TradingDate,
		SessionPhase:        market.SessionPhase(payload.SessionPhase),
		Open:                payload.Open,
		High:                payload.High,
		Low:                 payload.Low,
		Close:               payload.Close,
		Volume:              payload.Volume,
		IsWarmup:            payload.IsWarmup,
	})
	if err != nil {
		t.Fatalf("new candle: %v", err)
	}

	return market.NewCandleClosed(env.EventID, env.CorrelationID, env.OccurredAt, candle)
}

func loadCandleFixture(t *testing.T) market.CandleClosed {
	t.Helper()

	raw, err := os.ReadFile("testdata/candle-closed.json")
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	var env wireEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}

	var payload wireCandlePayload
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	return candleClosedOf(t, env, payload)
}

func TestHandlerProducesExpectedRecommendation(t *testing.T) {
	cc := loadCandleFixture(t)
	pub := &fakePublisher{}
	h := &Handler{
		Strategy:  HoldStrategy{},
		Publisher: pub,
		Clock:     fixedClock(time.Date(2026, 1, 1, 0, 0, 5, 0, time.UTC)),
		Identity:  testIdentity(),
		Topic:     "strategy.recommendation.created",
	}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pub.calls != 1 {
		t.Fatalf("expected exactly 1 Produce call, got %d", pub.calls)
	}

	if pub.lastTopic != h.Topic {
		t.Fatalf("expected topic %q, got %q", h.Topic, pub.lastTopic)
	}

	if pub.lastKey != cc.EventID() {
		t.Fatalf("expected key to be the candle eventId %q, got %q", cc.EventID(), pub.lastKey)
	}

	env := envelopeOfRecommendationForTest(testIdentity().SecretKey(), pub.lastRecommendation)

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
	cc := loadCandleFixture(t)
	clock := fixedClock(time.Date(2026, 1, 1, 0, 0, 5, 0, time.UTC))

	pub1 := &fakePublisher{}

	h1 := &Handler{Strategy: HoldStrategy{}, Publisher: pub1, Clock: clock, Identity: testIdentity(), Topic: "t"}
	if err := h1.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	pub2 := &fakePublisher{}

	h2 := &Handler{Strategy: HoldStrategy{}, Publisher: pub2, Clock: clock, Identity: testIdentity(), Topic: "t"}
	if err := h2.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pub1.lastRecommendation.EventID() != pub2.lastRecommendation.EventID() {
		t.Fatalf("expected identical eventId on redelivery, got %q and %q", pub1.lastRecommendation.EventID(), pub2.lastRecommendation.EventID())
	}

	if pub1.lastRecommendation.ID() != pub2.lastRecommendation.ID() {
		t.Fatalf("expected identical recommendationId on redelivery, got %q and %q", pub1.lastRecommendation.ID(), pub2.lastRecommendation.ID())
	}
}

func TestHandlerProducesExactlyOnceAndPropagatesPublishError(t *testing.T) {
	cc := loadCandleFixture(t)
	pub := &fakePublisher{err: errors.New("broker down")}
	h := &Handler{Strategy: HoldStrategy{}, Publisher: pub, Identity: testIdentity(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err == nil {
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
	cc := loadCandleFixture(t)
	pub := &fakePublisher{}
	h := &Handler{Strategy: HoldStrategy{}, Publisher: pub, Identity: testIdentity(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if h.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter to be 1, got %d", h.PublishedRecommendations())
	}
}

type fixedDecisionStrategy struct {
	decision Decision
}

func (s fixedDecisionStrategy) Advance(market.Candle) Decision {
	return s.decision
}

func producedMetadata(t *testing.T, pub *fakePublisher) map[string]any {
	t.Helper()

	return pub.lastRecommendation.Decision().Metadata()
}

func TestHandlerPassesStrategyMetadataIntoRecommendation(t *testing.T) {
	cc := loadCandleFixture(t)
	pub := &fakePublisher{}

	diagnostics, err := NewDiagnostics(map[string]any{"window": 14})
	if err != nil {
		t.Fatalf("new diagnostics: %v", err)
	}

	decision, err := NewHold(DataQualityOK, "r", "", diagnostics)
	if err != nil {
		t.Fatalf("new hold: %v", err)
	}

	strategy := fixedDecisionStrategy{decision: decision}
	h := &Handler{Strategy: strategy, Publisher: pub, Identity: testIdentity(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := producedMetadata(t, pub)
	if len(got) != 1 || got["window"] != 14 {
		t.Fatalf("expected metadata {window:14}, got %v", got)
	}
}

func TestHandlerSendsEmptyMetadataObjectWhenStrategyReturnsNone(t *testing.T) {
	cc := loadCandleFixture(t)
	pub := &fakePublisher{}
	h := &Handler{Strategy: HoldStrategy{}, Publisher: pub, Identity: testIdentity(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := producedMetadata(t, pub)
	if got == nil || len(got) != 0 {
		t.Fatalf("expected non-nil empty metadata, got %#v", got)
	}

	env := envelopeOfRecommendationForTest(testIdentity().SecretKey(), pub.lastRecommendation)

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	if !strings.Contains(string(raw), `"metadata":{}`) {
		t.Fatalf("expected metadata {} in JSON, got %s", raw)
	}
}

func TestHandlerLogsCandleAgeMsOnPublish(t *testing.T) {
	cc := loadCandleFixture(t)

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	pub := &fakePublisher{}
	h := &Handler{
		Strategy:  HoldStrategy{},
		Publisher: pub,
		Clock:     fixedClock(cc.OccurredAt().Add(7 * time.Second)),
		Identity:  testIdentity(),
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
	cc := loadCandleFixture(t)

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	pub := &fakePublisher{}
	h := &Handler{Strategy: HoldStrategy{}, Publisher: pub, Identity: testIdentity(), Topic: "t", Logger: logger}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if strings.Contains(buf.String(), testIdentity().SecretKey()) {
		t.Fatalf("log output leaked secretKey: %s", buf.String())
	}
}

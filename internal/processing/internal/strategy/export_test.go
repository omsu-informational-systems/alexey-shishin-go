package strategy

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/accounttest"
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

func testIdentity() identity.Identity {
	return accounttest.IdentityWith(identity.IdentitySpec{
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
		RunID:   payload.RunID,
		GroupID: payload.GroupID,
		Instrument: market.Instrument{
			Ticker:   payload.Instrument.Ticker,
			FIGI:     payload.Instrument.FIGI,
			Currency: payload.Instrument.Currency,
			LotSize:  payload.Instrument.LotSize,
		},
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

type WireEnvelopeForTest = wireEnvelope

type WireCandlePayloadForTest = wireCandlePayload

type WireInstrumentForTest = wireInstrument

var (
	TestIdentityForTest      = testIdentity
	FixedClockForTest        = fixedClock
	CandleClosedForTest      = candleClosedOf
	DeterministicIDForTest   = deterministicID
	LoadCandleFixtureForTest = loadCandleFixture
)

func NewRawDecisionForTest(signal Signal, confidence float64, suggestedQuantity int, dataQuality DataQuality, reason string) Decision {
	return Decision{
		signal:            signal,
		confidence:        confidence,
		suggestedQuantity: suggestedQuantity,
		dataQuality:       dataQuality,
		reason:            reason,
	}
}

func NewRawDecisionFullForTest(
	signal Signal,
	confidence float64,
	quantity int,
	dataQuality DataQuality,
	reason string,
	positionEffect PositionEffect,
	targetPosition int,
	hasTargetPosition bool,
	diagnostics Diagnostics,
) Decision {
	return Decision{
		signal:            signal,
		confidence:        confidence,
		suggestedQuantity: quantity,
		dataQuality:       dataQuality,
		reason:            reason,
		positionEffect:    positionEffect,
		targetPosition:    targetPosition,
		hasTargetPosition: hasTargetPosition,
		rule:              Rule("NO_SIGNAL"),
		diagnostics:       diagnostics,
	}
}

func NewRawDiagnosticsForTest(values map[string]any) Diagnostics {
	return Diagnostics{values: values}
}

func (h *Handler) BuildRecommendationForTest(cc market.CandleClosed, decision Decision, start time.Time) (Recommendation, error) {
	return h.buildRecommendation(cc, decision, start)
}

func (h *Handler) ClockNowForTest() time.Time {
	return h.clockNow()
}

type CallLogForTest struct {
	calls []string
}

func (l *CallLogForTest) Add(call string) {
	l.calls = append(l.calls, call)
}

func (l *CallLogForTest) Calls() []string {
	return l.calls
}

type FakePublisherForTest struct {
	Calls              int
	LastTopic          string
	LastKey            string
	LastRecommendation Recommendation
	LastCtx            context.Context
	CtxErr             error
	Err                error
	Log                *CallLogForTest
}

func (p *FakePublisherForTest) Publish(ctx context.Context, topic, key string, recommendation Recommendation) error {
	if p.Log != nil {
		p.Log.Add("Publish")
	}

	p.LastCtx = ctx
	p.CtxErr = ctx.Err()
	p.Calls++
	p.LastTopic = topic
	p.LastKey = key
	p.LastRecommendation = recommendation

	return p.Err
}

type FakeCandleHandlerForTest struct {
	Calls            int
	LastCandleClosed market.CandleClosed
	Err              error
}

func (f *FakeCandleHandlerForTest) HandleCandle(_ context.Context, cc market.CandleClosed) error {
	f.Calls++
	f.LastCandleClosed = cc

	return f.Err
}

type HoldStrategyForTest struct{}

func (HoldStrategyForTest) Advance(market.Candle) Decision {
	d, err := NewHold(DataQualityOK, "hold for test", "", Diagnostics{})
	if err != nil {
		panic(err)
	}

	return d
}

type FixedDecisionStrategyForTest struct {
	Decision Decision
}

func (s FixedDecisionStrategyForTest) Advance(market.Candle) Decision {
	return s.Decision
}

type PanickingStrategyForTest struct{}

func (PanickingStrategyForTest) Advance(market.Candle) Decision {
	panic("boom")
}

type FakeJournalForTest struct {
	Log         *CallLogForTest
	PriorResult Prior
	PriorErr    error
	RecordErr   error
	MarkErr     error

	Recorded     []Recommendation
	MarkedIDs    []string
	RecordCtx    context.Context
	RecordCtxErr error
	MarkCtx      context.Context
	MarkCtxErr   error
}

func (j *FakeJournalForTest) Prior(_ context.Context, _ market.CandleClosed) (Prior, error) {
	j.Log.Add("Prior")

	return j.PriorResult, j.PriorErr
}

func (j *FakeJournalForTest) Record(ctx context.Context, _ market.CandleClosed, recommendation Recommendation) error {
	j.Log.Add("Record")
	j.RecordCtx = ctx
	j.RecordCtxErr = ctx.Err()
	j.Recorded = append(j.Recorded, recommendation)

	return j.RecordErr
}

func (j *FakeJournalForTest) MarkPublished(ctx context.Context, sourceEventID string) error {
	j.Log.Add("MarkPublished")
	j.MarkCtx = ctx
	j.MarkCtxErr = ctx.Err()
	j.MarkedIDs = append(j.MarkedIDs, sourceEventID)

	return j.MarkErr
}

type CountingStrategyForTest struct {
	Calls int
}

func (s *CountingStrategyForTest) Advance(market.Candle) Decision {
	s.Calls++

	diagnostics, err := NewDiagnostics(map[string]any{"window": 3})
	if err != nil {
		panic(err)
	}

	d, err := NewHold(DataQualityOK, "r", "", diagnostics)
	if err != nil {
		panic(err)
	}

	return d
}

type JournalFixtureForTest struct {
	Handler  *Handler
	Journal  *FakeJournalForTest
	Pub      *FakePublisherForTest
	Strategy *CountingStrategyForTest
	Log      *CallLogForTest
	Logs     *bytes.Buffer
}

func NewJournalFixtureForTest() JournalFixtureForTest {
	log := &CallLogForTest{}
	logs := &bytes.Buffer{}
	journal := &FakeJournalForTest{Log: log}
	pub := &FakePublisherForTest{Log: log}
	strat := &CountingStrategyForTest{}
	handler := &Handler{
		Strategy:  strat,
		Publisher: pub,
		Clock:     fixedClock(time.Date(2026, 1, 1, 0, 0, 5, 0, time.UTC)),
		Identity:  testIdentity(),
		Topic:     "t",
		Logger:    slog.New(slog.NewTextHandler(logs, nil)),
		Journal:   journal,
	}

	return JournalFixtureForTest{Handler: handler, Journal: journal, Pub: pub, Strategy: strat, Log: log, Logs: logs}
}

package ledger

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy/vwap"
)

var (
	errBoom        = errors.New("boom")
	testSeriesKey  = strategy.SeriesKey{RunID: "run-1", Ticker: "SBER"}
	candleBaseTime = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
)

type fakeStore struct {
	processed    map[string]Processed
	states       map[strategy.SeriesKey]StateRecord
	decisions    []DecisionRecord
	observations []ObservationRecord
	marked       []string

	loadStateCalls int

	observationCtx    context.Context
	observationCtxErr error

	findErr            error
	saveDecisionErr    error
	saveObservationErr error
	markErr            error
	loadStateErr       error
	loadStatesErr      error
	lastSequenceErr    error

	statesList        []StateRecord
	lastSequence      int64
	lastSequenceFound bool
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		processed: map[string]Processed{},
		states:    map[strategy.SeriesKey]StateRecord{},
	}
}

func (s *fakeStore) FindCandle(_ context.Context, sourceEventID string) (Processed, bool, error) {
	if s.findErr != nil {
		return Processed{}, false, s.findErr
	}
	processed, found := s.processed[sourceEventID]
	return processed, found, nil
}

func (s *fakeStore) SaveDecision(_ context.Context, record DecisionRecord) error {
	if s.saveDecisionErr != nil {
		err := s.saveDecisionErr
		s.saveDecisionErr = nil
		return err
	}
	s.decisions = append(s.decisions, record)
	s.processed[record.Candle.SourceEventID] = Processed{Disposition: DispositionDecided, Envelope: record.Recommendation.Envelope}
	s.states[record.State.Key] = record.State
	return nil
}

func (s *fakeStore) SaveObservation(ctx context.Context, record ObservationRecord) error {
	s.observationCtx = ctx
	s.observationCtxErr = ctx.Err()
	if s.saveObservationErr != nil {
		err := s.saveObservationErr
		s.saveObservationErr = nil
		return err
	}
	s.observations = append(s.observations, record)
	s.processed[record.Candle.SourceEventID] = Processed{Disposition: DispositionObserved}
	s.states[record.State.Key] = record.State
	return nil
}

func (s *fakeStore) MarkPublished(_ context.Context, sourceEventID string) error {
	if s.markErr != nil {
		return s.markErr
	}
	s.marked = append(s.marked, sourceEventID)
	processed := s.processed[sourceEventID]
	processed.Published = true
	s.processed[sourceEventID] = processed
	return nil
}

func (s *fakeStore) LoadState(_ context.Context, key strategy.SeriesKey) (StateRecord, bool, error) {
	s.loadStateCalls++
	if s.loadStateErr != nil {
		return StateRecord{}, false, s.loadStateErr
	}
	record, found := s.states[key]
	return record, found, nil
}

func (s *fakeStore) LoadStates(context.Context) ([]StateRecord, error) {
	if s.loadStatesErr != nil {
		return nil, s.loadStatesErr
	}
	return s.statesList, nil
}

func (s *fakeStore) LastProcessedSequenceNumber(context.Context) (int64, bool, error) {
	if s.lastSequenceErr != nil {
		return 0, false, s.lastSequenceErr
	}
	return s.lastSequence, s.lastSequenceFound, nil
}

type recordingPublisher struct {
	events []events.Envelope
	err    error
}

func (p *recordingPublisher) Produce(_ context.Context, _, _ string, event events.Envelope) error {
	if p.err != nil {
		return p.err
	}
	p.events = append(p.events, event)
	return nil
}

func (p *recordingPublisher) last(t *testing.T) events.RecommendationCreatedPayload {
	t.Helper()
	if len(p.events) == 0 {
		t.Fatalf("expected at least one published recommendation")
	}
	var payload events.RecommendationCreatedPayload
	if err := p.events[len(p.events)-1].DecodePayload(&payload); err != nil {
		t.Fatalf("decode published payload: %v", err)
	}
	return payload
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

func testVWAPParams() vwap.Params {
	return vwap.Params{Window: 5, MinCandles: 2, EntryDeviation: 0.05, ExitDeviation: 0.01, EntryLots: 1, AllowShort: true}
}

func newReversion(t *testing.T) *vwap.Reversion {
	t.Helper()
	reversion, err := vwap.New(testVWAPParams())
	if err != nil {
		t.Fatalf("new reversion: %v", err)
	}
	return reversion
}

func candleOf(n int, price float64) (events.Envelope, events.CandleClosedPayload) {
	ps := strconv.FormatFloat(price, 'f', -1, 64)
	env := events.Envelope{
		EventID:       fmt.Sprintf("candle-%d", n),
		EventType:     "market.candle.closed",
		SchemaVersion: events.SchemaVersion,
		OccurredAt:    candleBaseTime.Add(time.Duration(n) * time.Minute),
		CorrelationID: "corr-1",
		Producer:      "platform",
	}
	payload := events.CandleClosedPayload{
		RunID:          "run-1",
		Instrument:     events.Instrument{Ticker: "SBER"},
		SequenceNumber: int64(n),
		CandleTime:     candleBaseTime.Add(time.Duration(n) * time.Minute),
		TradingDate:    "2026-12-01",
		SessionPhase:   events.SessionPhaseMainSession,
		Open:           ps,
		High:           ps,
		Low:            ps,
		Close:          ps,
		Volume:         10,
	}
	return env, payload
}

type pipeline struct {
	store     *fakeStore
	reversion *vwap.Reversion
	publisher *recordingPublisher
	handler   *strategy.Handler
	stale     *StaleRecorder
	sync      *SeriesSync
	logs      *bytes.Buffer
}

func newPipeline(t *testing.T) *pipeline {
	t.Helper()
	store := newFakeStore()
	reversion := newReversion(t)
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	sync := NewSeriesSync(reversion, store, logger)
	publisher := &recordingPublisher{}
	handler := &strategy.Handler{
		Strategy:  reversion,
		Publisher: publisher,
		Clock:     strategy.ClockFunc(func() time.Time { return candleBaseTime.Add(time.Hour) }),
		Identity:  testIdentity(),
		Topic:     "strategy.recommendation.created",
		Logger:    logger,
		Journal:   NewJournal(store, reversion, sync),
	}
	return &pipeline{
		store:     store,
		reversion: reversion,
		publisher: publisher,
		handler:   handler,
		stale:     NewStaleRecorder(store, reversion, sync, logger),
		sync:      sync,
		logs:      logs,
	}
}

func (p *pipeline) decide(t *testing.T, n int, price float64) error {
	t.Helper()
	env, payload := candleOf(n, price)
	return p.handler.HandleCandle(context.Background(), env, payload)
}

func (p *pipeline) observe(t *testing.T, n int, price float64) error {
	t.Helper()
	env, payload := candleOf(n, price)
	return p.stale.HandleCandle(context.Background(), env, payload)
}

func decisionDigest(t *testing.T, payload events.RecommendationCreatedPayload) string {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"signal":     payload.Signal,
		"confidence": payload.Confidence,
		"quantity":   payload.SuggestedQuantity,
		"quality":    payload.DataQuality,
		"reason":     payload.Reason,
		"metadata":   payload.Metadata,
	})
	if err != nil {
		t.Fatalf("marshal digest: %v", err)
	}
	return string(raw)
}

func referenceDigest(t *testing.T, reference *vwap.Reversion, n int, price float64) string {
	t.Helper()
	_, payload := candleOf(n, price)
	decision := reference.Decide(payload)
	return decisionDigest(t, events.RecommendationCreatedPayload{
		Signal:            decision.Signal,
		Confidence:        decision.Confidence,
		SuggestedQuantity: decision.SuggestedQuantity,
		DataQuality:       decision.DataQuality,
		Reason:            decision.Reason,
		Metadata:          decision.Metadata,
	})
}

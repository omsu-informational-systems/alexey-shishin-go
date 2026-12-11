package ledger_test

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

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap"
)

var (
	errBoom        = errors.New("boom")
	testSeriesKey  = market.SeriesKey{RunID: "run-1", Ticker: "SBER"}
	candleBaseTime = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
)

type testState struct {
	name string
	data []byte
}

func (s testState) StrategyName() string { return s.name }

type candleHandler interface {
	HandleCandle(ctx context.Context, cc market.CandleClosed) error
}

type fakeStore struct {
	processed    map[string]ledger.Processed
	states       map[market.SeriesKey]ledger.StateRecord
	decisions    []ledger.DecisionRecord
	observations []ledger.ObservationRecord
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

	statesList        []ledger.StateRecord
	lastSequence      int64
	lastSequenceFound bool
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		processed: map[string]ledger.Processed{},
		states:    map[market.SeriesKey]ledger.StateRecord{},
	}
}

func (s *fakeStore) FindCandle(_ context.Context, sourceEventID string) (ledger.Processed, bool, error) {
	if s.findErr != nil {
		return ledger.Processed{}, false, s.findErr
	}

	processed, found := s.processed[sourceEventID]

	return processed, found, nil
}

func (s *fakeStore) SaveDecision(_ context.Context, record ledger.DecisionRecord) error {
	if _, found := s.processed[record.Candle.SourceEventID]; found {
		return ledger.ErrAlreadyRecorded
	}

	if s.saveDecisionErr != nil {
		err := s.saveDecisionErr
		s.saveDecisionErr = nil

		return err
	}

	s.decisions = append(s.decisions, record)
	s.processed[record.Candle.SourceEventID] = ledger.Processed{
		Disposition:    ledger.DispositionDecided,
		Recommendation: record.Recommendation,
	}
	s.states[record.State.Key] = record.State

	return nil
}

func (s *fakeStore) SaveObservation(ctx context.Context, record ledger.ObservationRecord) error {
	s.observationCtx = ctx

	s.observationCtxErr = ctx.Err()
	if _, found := s.processed[record.Candle.SourceEventID]; found {
		return ledger.ErrAlreadyRecorded
	}

	if s.saveObservationErr != nil {
		err := s.saveObservationErr
		s.saveObservationErr = nil

		return err
	}

	s.observations = append(s.observations, record)
	s.processed[record.Candle.SourceEventID] = ledger.Processed{Disposition: ledger.DispositionObserved}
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

func (s *fakeStore) LoadState(_ context.Context, key market.SeriesKey) (ledger.StateRecord, bool, error) {
	s.loadStateCalls++
	if s.loadStateErr != nil {
		return ledger.StateRecord{}, false, s.loadStateErr
	}

	record, found := s.states[key]

	return record, found, nil
}

func (s *fakeStore) LoadStates(context.Context) ([]ledger.StateRecord, error) {
	if s.loadStatesErr != nil {
		return nil, s.loadStatesErr
	}

	return s.statesList, nil
}

func (s *fakeStore) LastProcessedSequenceNumber(context.Context) (ledger.SequenceLookup, error) {
	if s.lastSequenceErr != nil {
		return ledger.SequenceLookup{}, s.lastSequenceErr
	}

	return ledger.SequenceLookup{Value: s.lastSequence, Found: s.lastSequenceFound}, nil
}

type recordingPublisher struct {
	events   []strategy.Recommendation
	err      error
	identity account.Identity
}

func (p *recordingPublisher) Publish(_ context.Context, _, _ string, recommendation strategy.Recommendation) error {
	if p.err != nil {
		return p.err
	}

	p.events = append(p.events, recommendation)

	return nil
}

type publishedRecommendationFields struct {
	RecommendationID  string
	SourceEventID     string
	RunID             string
	SequenceNumber    int64
	Instrument        string
	StrategyID        string
	AccountID         string
	GroupID           string
	SecretKey         string
	Signal            string
	Confidence        float64
	SuggestedQuantity int
	DataQuality       string
	Reason            string
	ProcessingTimeMs  int64
	Metadata          map[string]any
}

func (p *recordingPublisher) last(t *testing.T) publishedRecommendationFields {
	t.Helper()

	if len(p.events) == 0 {
		t.Fatalf("expected at least one published recommendation")
	}

	rec := p.events[len(p.events)-1]
	decision := rec.Decision()
	payload := publishedRecommendationFields{
		RecommendationID:  rec.ID(),
		SourceEventID:     rec.SourceEventID(),
		RunID:             rec.RunID(),
		SequenceNumber:    rec.SequenceNumber(),
		Instrument:        rec.Ticker(),
		StrategyID:        rec.StrategyID(),
		AccountID:         rec.AccountID(),
		GroupID:           rec.GroupID(),
		SecretKey:         p.identity.SecretKey(),
		Signal:            string(decision.Signal()),
		Confidence:        decision.Confidence(),
		SuggestedQuantity: decision.SuggestedQuantity(),
		DataQuality:       string(decision.DataQuality()),
		Reason:            decision.Reason(),
		ProcessingTimeMs:  rec.ProcessingTime().Milliseconds(),
		Metadata:          ledger.MetadataOrEmpty(decision.Metadata()),
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	var roundTripped publishedRecommendationFields
	if err := json.Unmarshal(raw, &roundTripped); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}

	return roundTripped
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

func candleOf(n int, price float64) market.CandleClosed {
	ps := strconv.FormatFloat(price, 'f', -1, 64)
	candleTime := candleBaseTime.Add(time.Duration(n) * time.Minute)

	candle, err := market.NewCandle(market.CandleParams{
		RunID:               "run-1",
		Instrument:          market.Instrument{Ticker: "SBER"},
		SequenceNumber:      int64(n),
		CandleTime:          candleTime,
		ReportedTradingDate: "2026-12-01",
		SessionPhase:        market.SessionPhaseMainSession,
		Open:                ps,
		High:                ps,
		Low:                 ps,
		Close:               ps,
		Volume:              10,
	})
	if err != nil {
		panic(err)
	}

	return market.NewCandleClosed(fmt.Sprintf("candle-%d", n), "corr-1", candleTime, candle)
}

type pipeline struct {
	store     *fakeStore
	reversion *vwap.Reversion
	publisher *recordingPublisher
	handler   *strategy.Handler
	stale     *ledger.StaleRecorder
	sync      *ledger.SeriesSync
	logs      *bytes.Buffer
}

func newPipeline(t *testing.T) *pipeline {
	t.Helper()

	store := newFakeStore()
	reversion := newReversion(t)
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	sync := ledger.NewSeriesSync(reversion, store, logger)
	publisher := &recordingPublisher{identity: testIdentity()}
	handler := &strategy.Handler{
		Strategy:  reversion,
		Publisher: publisher,
		Clock:     strategy.ClockFunc(func() time.Time { return candleBaseTime.Add(time.Hour) }),
		Identity:  testIdentity(),
		Topic:     "strategy.recommendation.created",
		Logger:    logger,
		Journal:   ledger.NewJournal(store, reversion, sync),
	}

	return &pipeline{
		store:     store,
		reversion: reversion,
		publisher: publisher,
		handler:   handler,
		stale:     ledger.NewStaleRecorder(store, reversion, sync, logger),
		sync:      sync,
		logs:      logs,
	}
}

func (p *pipeline) decide(t *testing.T, n int, price float64) error {
	t.Helper()

	cc := candleOf(n, price)

	return p.handler.HandleCandle(context.Background(), cc)
}

func (p *pipeline) observe(t *testing.T, n int, price float64) error {
	t.Helper()

	cc := candleOf(n, price)

	return p.stale.HandleCandle(context.Background(), cc)
}

func decisionDigest(t *testing.T, payload publishedRecommendationFields) string {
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

	cc := candleOf(n, price)
	decision := reference.Advance(cc.Candle())

	return decisionDigest(t, publishedRecommendationFields{
		Signal:            string(decision.Signal()),
		Confidence:        decision.Confidence(),
		SuggestedQuantity: decision.SuggestedQuantity(),
		DataQuality:       string(decision.DataQuality()),
		Reason:            decision.Reason(),
		Metadata:          decision.Metadata(),
	})
}

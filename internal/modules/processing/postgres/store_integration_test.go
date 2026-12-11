package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger/storecontract"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/postgres/postgrestest"
)

var storeKey = market.SeriesKey{RunID: "run-1", Ticker: "SBER"}

func rawStateData(t *testing.T, state ledger.StateRecord) []byte {
	t.Helper()

	raw, ok := state.State.(storecontract.RawState)
	if !ok {
		t.Fatalf("expected a storecontract.RawState, got %T", state.State)
	}

	return raw.Data
}

func candleRecord(id string, sequence int64, disposition string) ledger.CandleRecord {
	return ledger.CandleRecord{
		SourceEventID:  id,
		CorrelationID:  "corr-1",
		OccurredAt:     time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		RunID:          storeKey.RunID,
		Ticker:         storeKey.Ticker,
		SequenceNumber: sequence,
		CandleTime:     time.Date(2026, 12, 1, 10, int(sequence), 0, 0, time.UTC),
		TradingDate:    "2026-12-01",
		SessionPhase:   "MAIN_SESSION",
		Open:           "99",
		High:           "101",
		Low:            "98",
		Close:          "100",
		Volume:         1000,
		Disposition:    disposition,
	}
}

func recommendationRecord(sourceID, recommendationID, eventID string, sequence int64) ledger.RecommendationRecord {
	return ledger.RecommendationRecord{
		RecommendationID: recommendationID,
		EventID:          eventID,
		SourceEventID:    sourceID,
		CorrelationID:    "corr-1",
		CausationID:      sourceID,
		OccurredAt:       time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		Producer:         "vwap-reversion",
		AccountID:        "acc-1",
		StrategyID:       "strat-1",
		GroupID:          "group-1",
		RunID:            storeKey.RunID,
		Ticker:           storeKey.Ticker,
		SequenceNumber:   sequence,
		Signal:           "HOLD",
		DataQuality:      "OK",
		Reason:           "warmup",
		Metadata:         map[string]any{"windowSize": float64(3)},
	}
}

func stateRecord(sourceID string, sequence int64, state string) ledger.StateRecord {
	return ledger.StateRecord{
		Key:                storeKey,
		Strategy:           "vwap-reversion",
		State:              storecontract.RawState{Name: "vwap-reversion", Data: []byte(state)},
		LastSequenceNumber: sequence,
		LastSourceEventID:  sourceID,
	}
}

func decision(sourceID, recommendationID, eventID string, sequence int64, state string) ledger.DecisionRecord {
	return ledger.DecisionRecord{
		Candle:         candleRecord(sourceID, sequence, ledger.DispositionDecided),
		Recommendation: recommendationRecord(sourceID, recommendationID, eventID, sequence),
		State:          stateRecord(sourceID, sequence, state),
	}
}

func count(t *testing.T, database *postgrestest.Database, table string) int {
	t.Helper()

	var n int
	if err := database.DB.Pool().QueryRow(context.Background(), "select count(*) from "+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}

	return n
}

func TestStoreSaveDecisionPersistsCandleRecommendationAndState(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)
	ctx := context.Background()

	if err := database.Store.SaveDecision(ctx, decision("c-1", "rec-1", "evt-1", 1, `{"windowSize":1}`)); err != nil {
		t.Fatalf("save decision: %v", err)
	}

	processed, found, err := database.Store.FindCandle(ctx, "c-1")
	if err != nil || !found {
		t.Fatalf("find candle: found=%v err=%v", found, err)
	}

	if processed.Disposition != ledger.DispositionDecided || processed.Published || processed.Recommendation.EventID == "" {
		t.Fatalf("expected a pending decided candle with an envelope, got %+v", processed)
	}

	state, found, err := database.Store.LoadState(ctx, storeKey)
	if err != nil || !found {
		t.Fatalf("load state: found=%v err=%v", found, err)
	}

	if state.Strategy != "vwap-reversion" || state.LastSequenceNumber != 1 || state.LastSourceEventID != "c-1" {
		t.Fatalf("unexpected state %+v", state)
	}

	var restored map[string]any
	if err := json.Unmarshal(rawStateData(t, state), &restored); err != nil || restored["windowSize"] != float64(1) {
		t.Fatalf("unexpected stored state json %s (%v)", rawStateData(t, state), err)
	}
}

func TestStoreMarkPublishedFlipsFindCandleToPublished(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)

	ctx := context.Background()
	if err := database.Store.SaveDecision(ctx, decision("c-1", "rec-1", "evt-1", 1, `{}`)); err != nil {
		t.Fatalf("save decision: %v", err)
	}

	if err := database.Store.MarkPublished(ctx, "c-1"); err != nil {
		t.Fatalf("mark published: %v", err)
	}

	if err := database.Store.MarkPublished(ctx, "c-1"); err != nil {
		t.Fatalf("repeated mark published must be harmless: %v", err)
	}

	if err := database.Store.MarkPublished(ctx, "unknown"); err != nil {
		t.Fatalf("mark published of an unknown candle must be harmless: %v", err)
	}

	processed, found, err := database.Store.FindCandle(ctx, "c-1")
	if err != nil || !found || !processed.Published {
		t.Fatalf("expected a published candle, got %+v found=%v err=%v", processed, found, err)
	}
}

func TestStoreRejectsRepeatedSourceEventIDWithErrAlreadyRecorded(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)

	ctx := context.Background()
	if err := database.Store.SaveDecision(ctx, decision("c-1", "rec-1", "evt-1", 1, `{"v":1}`)); err != nil {
		t.Fatalf("save decision: %v", err)
	}

	err := database.Store.SaveDecision(ctx, decision("c-1", "rec-2", "evt-2", 1, `{"v":2}`))

	if !errors.Is(err, ledger.ErrAlreadyRecorded) {
		t.Fatalf("expected ErrAlreadyRecorded, got %v", err)
	}

	if errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("a duplicate is not an availability failure")
	}

	if count(t, database, "candles") != 1 || count(t, database, "recommendations") != 1 {
		t.Fatalf("expected one candle and one recommendation after a duplicate")
	}

	state, _, _ := database.Store.LoadState(ctx, storeKey)

	data := rawStateData(t, state)
	if !strings.Contains(string(data), `"v": 1`) && !strings.Contains(string(data), `"v":1`) {
		t.Fatalf("expected the state of the first write to survive, got %s", data)
	}
}

func TestStoreRepeatedObservationOfSameCandleReturnsErrAlreadyRecorded(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)
	ctx := context.Background()

	observation := ledger.ObservationRecord{
		Candle: candleRecord("c-1", 1, ledger.DispositionObserved),
		State:  stateRecord("c-1", 1, `{}`),
	}
	if err := database.Store.SaveObservation(ctx, observation); err != nil {
		t.Fatalf("save observation: %v", err)
	}

	if err := database.Store.SaveObservation(ctx, observation); !errors.Is(err, ledger.ErrAlreadyRecorded) {
		t.Fatalf("expected ErrAlreadyRecorded, got %v", err)
	}
}

func TestStoreRollsBackWholeTransactionOnRecommendationIDConflict(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)

	ctx := context.Background()
	if err := database.Store.SaveDecision(ctx, decision("c-1", "rec-1", "evt-1", 1, `{"v":1}`)); err != nil {
		t.Fatalf("save decision: %v", err)
	}

	err := database.Store.SaveDecision(ctx, decision("c-2", "rec-1", "evt-2", 2, `{"v":2}`))
	if err == nil {
		t.Fatalf("expected the recommendation_id conflict to fail")
	}

	if errors.Is(err, ledger.ErrAlreadyRecorded) || errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("expected a plain permanent error, got %v", err)
	}

	if _, found, _ := database.Store.FindCandle(ctx, "c-2"); found {
		t.Fatalf("expected the candle insert to be rolled back")
	}

	if count(t, database, "candles") != 1 || count(t, database, "recommendations") != 1 {
		t.Fatalf("expected nothing from the failed transaction to remain")
	}

	state, _, _ := database.Store.LoadState(ctx, storeKey)
	if state.LastSourceEventID != "c-1" {
		t.Fatalf("expected the state upsert to be rolled back, got %+v", state)
	}
}

func TestStoreRollsBackStateWhenObservationCandleIsRejected(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)

	ctx := context.Background()
	if err := database.Store.SaveDecision(ctx, decision("c-1", "rec-1", "evt-1", 1, `{"v":1}`)); err != nil {
		t.Fatalf("save decision: %v", err)
	}

	bad := ledger.ObservationRecord{
		Candle: candleRecord("c-2", 2, "BROKEN"),
		State:  stateRecord("c-2", 2, `{"v":2}`),
	}
	if err := database.Store.SaveObservation(ctx, bad); err == nil {
		t.Fatalf("expected the disposition check to fail")
	}

	state, _, _ := database.Store.LoadState(ctx, storeKey)
	if state.LastSourceEventID != "c-1" || count(t, database, "candles") != 1 {
		t.Fatalf("expected the failed observation to leave no trace, got %+v", state)
	}
}

func TestStoreSaveObservationRecordsObservedCandleAndUpdatesState(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)

	ctx := context.Background()
	if err := database.Store.SaveDecision(ctx, decision("c-1", "rec-1", "evt-1", 1, `{"v":1}`)); err != nil {
		t.Fatalf("save decision: %v", err)
	}

	err := database.Store.SaveObservation(ctx, ledger.ObservationRecord{
		Candle: candleRecord("c-2", 2, ledger.DispositionObserved),
		State:  stateRecord("c-2", 2, `{"v":2}`),
	})
	if err != nil {
		t.Fatalf("save observation: %v", err)
	}

	processed, found, err := database.Store.FindCandle(ctx, "c-2")
	if err != nil || !found || processed.Disposition != ledger.DispositionObserved || processed.Recommendation.EventID != "" || processed.Published {
		t.Fatalf("expected an observed candle without a recommendation, got %+v found=%v err=%v", processed, found, err)
	}

	state, _, _ := database.Store.LoadState(ctx, storeKey)
	if state.LastSequenceNumber != 2 || state.LastSourceEventID != "c-2" {
		t.Fatalf("expected the state to move to c-2, got %+v", state)
	}

	if count(t, database, "recommendations") != 1 || count(t, database, "strategy_state") != 1 {
		t.Fatalf("expected one recommendation and one state row")
	}
}

func TestStoreFindCandleOfUnknownEventIsNotFound(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)

	_, found, err := database.Store.FindCandle(context.Background(), "nope")

	if err != nil || found {
		t.Fatalf("expected not found without an error, got found=%v err=%v", found, err)
	}
}

func TestStoreLoadStateAndLoadStates(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)
	ctx := context.Background()

	if _, found, err := database.Store.LoadState(ctx, storeKey); err != nil || found {
		t.Fatalf("expected no state on an empty database, got found=%v err=%v", found, err)
	}

	if states, err := database.Store.LoadStates(ctx); err != nil || len(states) != 0 {
		t.Fatalf("expected no states on an empty database, got %v err=%v", states, err)
	}

	other := decision("c-2", "rec-2", "evt-2", 2, `{"v":2}`)
	other.Candle.Ticker, other.Recommendation.Ticker, other.State.Key = "GAZP", "GAZP", market.SeriesKey{RunID: "run-1", Ticker: "GAZP"}

	if err := database.Store.SaveDecision(ctx, decision("c-1", "rec-1", "evt-1", 1, `{"v":1}`)); err != nil {
		t.Fatalf("save first: %v", err)
	}

	if err := database.Store.SaveDecision(ctx, other); err != nil {
		t.Fatalf("save second: %v", err)
	}

	states, err := database.Store.LoadStates(ctx)
	if err != nil || len(states) != 2 {
		t.Fatalf("expected two states, got %v err=%v", states, err)
	}

	if states[0].Key.Ticker != "GAZP" || states[1].Key.Ticker != "SBER" {
		t.Fatalf("expected states ordered by key, got %+v", states)
	}
}

func TestStoreLastProcessedSequenceNumberFollowsProcessingOrder(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)
	ctx := context.Background()

	if lookup, err := database.Store.LastProcessedSequenceNumber(ctx); err != nil || lookup.Found {
		t.Fatalf("expected nothing on an empty database, got %+v err=%v", lookup, err)
	}

	if err := database.Store.SaveDecision(ctx, decision("c-1", "rec-1", "evt-1", 10, `{}`)); err != nil {
		t.Fatalf("save first: %v", err)
	}

	if err := database.Store.SaveObservation(ctx, ledger.ObservationRecord{
		Candle: candleRecord("c-2", 4, ledger.DispositionObserved),
		State:  stateRecord("c-2", 4, `{}`),
	}); err != nil {
		t.Fatalf("save second: %v", err)
	}

	lookup, err := database.Store.LastProcessedSequenceNumber(ctx)
	if err != nil || !lookup.Found || lookup.Value != 4 {
		t.Fatalf("expected the sequence number of the most recently processed candle (4), got %+v err=%v", lookup, err)
	}
}

func TestStoreLeavesNoRecommendationWithoutCandle(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)
	ctx := context.Background()

	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("c-%d", i)
		if err := database.Store.SaveDecision(ctx, decision(id, "rec-"+id, "evt-"+id, int64(i), `{}`)); err != nil {
			t.Fatalf("save %s: %v", id, err)
		}
	}

	_ = database.Store.SaveDecision(ctx, decision("c-9", "rec-c-1", "evt-c-9", 9, `{}`))

	var orphans int

	err := database.DB.Pool().QueryRow(ctx, `
select count(*) from recommendations r left join candles c using (source_event_id) where c.source_event_id is null`).Scan(&orphans)

	if err != nil || orphans != 0 {
		t.Fatalf("expected no orphan recommendations, got %d err=%v", orphans, err)
	}
}

func TestStoreKeepsSecretKeyOutOfTheTable(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)

	ctx := context.Background()
	if err := database.Store.SaveDecision(ctx, decision("c-1", "rec-1", "evt-1", 1, `{}`)); err != nil {
		t.Fatalf("save decision: %v", err)
	}

	var secret string

	err := database.DB.Pool().QueryRow(ctx, `select envelope -> 'payload' ->> 'secretKey' from recommendations`).Scan(&secret)

	if err != nil || secret != "" {
		t.Fatalf("expected an empty secretKey in the stored envelope, got %q err=%v", secret, err)
	}
}

func TestStoreAllowsSeveralCandlesForOneSeriesAndSequenceNumber(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)
	ctx := context.Background()

	if err := database.Store.SaveDecision(ctx, decision("c-1", "rec-1", "evt-1", 1, `{}`)); err != nil {
		t.Fatalf("save first: %v", err)
	}

	if err := database.Store.SaveDecision(ctx, decision("c-1-rerun", "rec-2", "evt-2", 1, `{}`)); err != nil {
		t.Fatalf("a rerun of the same run with another eventId must be accepted: %v", err)
	}
}

func TestStoreTimeoutIsReportedAsUnavailable(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	_, _, err := database.Store.FindCandle(ctx, "c-1")

	if !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for an expired deadline, got %v", err)
	}
}

func TestStoreStoppedPoolIsNotMistakenForUnavailable(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)
	database.DB.Close()

	err := database.Store.SaveDecision(context.Background(), decision("c-1", "rec-1", "evt-1", 1, `{}`))
	if err == nil {
		t.Fatalf("expected an error from a closed pool")
	}
}

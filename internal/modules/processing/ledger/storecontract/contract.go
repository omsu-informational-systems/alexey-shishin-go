package storecontract

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
)

type RawState struct {
	Name string
	Data []byte
}

func (r RawState) StrategyName() string { return r.Name }

type RawCodec struct{}

func (RawCodec) Encode(strategyName string, state ledger.State) ([]byte, error) {
	raw, ok := state.(RawState)
	if !ok {
		return nil, fmt.Errorf("storecontract: cannot encode state of type %T for strategy %q", state, strategyName)
	}

	return raw.Data, nil
}

func (RawCodec) Decode(strategyName string, data []byte) (ledger.State, error) {
	return RawState{Name: strategyName, Data: data}, nil
}

type Store interface {
	FindCandle(ctx context.Context, sourceEventID string) (ledger.Processed, bool, error)
	SaveDecision(ctx context.Context, record ledger.DecisionRecord) error
	SaveObservation(ctx context.Context, record ledger.ObservationRecord) error
	LoadState(ctx context.Context, key market.SeriesKey) (ledger.StateRecord, bool, error)
}

type Fixture struct {
	Key                 market.SeriesKey
	Decision            func(sourceEventID string, sequence int64) ledger.DecisionRecord
	Observation         func(sourceEventID string, sequence int64) ledger.ObservationRecord
	StateContainsMarker func(state ledger.StateRecord, sourceEventID string) bool
}

const secondSequenceNumber = 2

func Run(t *testing.T, newStore func(t *testing.T) Store, fixture Fixture) {
	t.Helper()

	t.Run("DuplicateSaveDecisionReturnsErrAlreadyRecordedWithoutWriting", func(t *testing.T) {
		runDuplicateSaveDecisionReturnsErrAlreadyRecordedWithoutWriting(t, newStore, fixture)
	})

	t.Run("DuplicateSaveObservationReturnsErrAlreadyRecordedWithoutWriting", func(t *testing.T) {
		runDuplicateSaveObservationReturnsErrAlreadyRecordedWithoutWriting(t, newStore, fixture)
	})

	t.Run("FindCandleAfterSaveObservationReportsObservedWithoutRecommendation", func(t *testing.T) {
		runFindCandleAfterSaveObservationReportsObservedWithoutRecommendation(t, newStore, fixture)
	})
}

func runDuplicateSaveDecisionReturnsErrAlreadyRecordedWithoutWriting(
	t *testing.T, newStore func(t *testing.T) Store, fixture Fixture,
) {
	t.Helper()

	store := newStore(t)
	ctx := context.Background()

	if err := store.SaveDecision(ctx, fixture.Decision("c-1", 1)); err != nil {
		t.Fatalf("save decision: %v", err)
	}

	err := store.SaveDecision(ctx, fixture.Decision("c-1", secondSequenceNumber))
	if !errors.Is(err, ledger.ErrAlreadyRecorded) {
		t.Fatalf("expected ErrAlreadyRecorded, got %v", err)
	}

	state, found, err := store.LoadState(ctx, fixture.Key)
	if err != nil || !found {
		t.Fatalf("load state: found=%v err=%v", found, err)
	}

	if !fixture.StateContainsMarker(state, "c-1") {
		t.Fatalf("expected the state of the first write to survive, got %+v", state)
	}
}

func runDuplicateSaveObservationReturnsErrAlreadyRecordedWithoutWriting(
	t *testing.T, newStore func(t *testing.T) Store, fixture Fixture,
) {
	t.Helper()

	store := newStore(t)
	ctx := context.Background()

	observation := fixture.Observation("c-1", 1)
	if err := store.SaveObservation(ctx, observation); err != nil {
		t.Fatalf("save observation: %v", err)
	}

	err := store.SaveObservation(ctx, observation)
	if !errors.Is(err, ledger.ErrAlreadyRecorded) {
		t.Fatalf("expected ErrAlreadyRecorded, got %v", err)
	}
}

func runFindCandleAfterSaveObservationReportsObservedWithoutRecommendation(
	t *testing.T, newStore func(t *testing.T) Store, fixture Fixture,
) {
	t.Helper()

	store := newStore(t)
	ctx := context.Background()

	if err := store.SaveObservation(ctx, fixture.Observation("c-1", 1)); err != nil {
		t.Fatalf("save observation: %v", err)
	}

	processed, found, err := store.FindCandle(ctx, "c-1")
	if err != nil || !found {
		t.Fatalf("find candle: found=%v err=%v", found, err)
	}

	if processed.Disposition != ledger.DispositionObserved || processed.Recommendation.EventID != "" {
		t.Fatalf("expected an observed candle without a recommendation, got %+v", processed)
	}
}

package ledger_test

import (
	"context"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger/storecontract"
)

type contractFakeStore struct {
	processed map[string]ledger.Processed
	states    map[market.SeriesKey]ledger.StateRecord
}

func newContractFakeStore() *contractFakeStore {
	return &contractFakeStore{
		processed: map[string]ledger.Processed{},
		states:    map[market.SeriesKey]ledger.StateRecord{},
	}
}

func (s *contractFakeStore) FindCandle(_ context.Context, sourceEventID string) (ledger.Processed, bool, error) {
	processed, found := s.processed[sourceEventID]

	return processed, found, nil
}

func (s *contractFakeStore) SaveDecision(_ context.Context, record ledger.DecisionRecord) error {
	if _, found := s.processed[record.Candle.SourceEventID]; found {
		return ledger.ErrAlreadyRecorded
	}

	s.processed[record.Candle.SourceEventID] = ledger.Processed{Disposition: ledger.DispositionDecided, Recommendation: record.Recommendation}
	s.states[record.State.Key] = record.State

	return nil
}

func (s *contractFakeStore) SaveObservation(_ context.Context, record ledger.ObservationRecord) error {
	if _, found := s.processed[record.Candle.SourceEventID]; found {
		return ledger.ErrAlreadyRecorded
	}

	s.processed[record.Candle.SourceEventID] = ledger.Processed{Disposition: ledger.DispositionObserved}
	s.states[record.State.Key] = record.State

	return nil
}

func (s *contractFakeStore) LoadState(_ context.Context, key market.SeriesKey) (ledger.StateRecord, bool, error) {
	record, found := s.states[key]

	return record, found, nil
}

var contractKey = market.SeriesKey{RunID: "run-contract", Ticker: "SBER"}

func contractCandle(id string, sequence int64, disposition string) ledger.CandleRecord {
	return ledger.CandleRecord{
		SourceEventID:  id,
		CorrelationID:  "corr-1",
		OccurredAt:     time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		RunID:          contractKey.RunID,
		Ticker:         contractKey.Ticker,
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

func contractState(sourceID string, sequence int64) ledger.StateRecord {
	return ledger.StateRecord{
		Key:                contractKey,
		Strategy:           "vwap-reversion",
		State:              storecontract.RawState{Name: "vwap-reversion", Data: []byte(`{}`)},
		LastSequenceNumber: sequence,
		LastSourceEventID:  sourceID,
	}
}

func TestFakeStoreSatisfiesStoreContract(t *testing.T) {
	t.Parallel()

	storecontract.Run(t, func(_ *testing.T) storecontract.Store {
		return newContractFakeStore()
	}, storecontract.Fixture{
		Key: contractKey,
		Decision: func(sourceEventID string, sequence int64) ledger.DecisionRecord {
			return ledger.DecisionRecord{
				Candle: contractCandle(sourceEventID, sequence, ledger.DispositionDecided),
				Recommendation: ledger.RecommendationRecord{
					RecommendationID: "rec-" + sourceEventID,
					EventID:          "evt-" + sourceEventID,
					SourceEventID:    sourceEventID,
					RunID:            contractKey.RunID,
					Ticker:           contractKey.Ticker,
					SequenceNumber:   sequence,
				},
				State: contractState(sourceEventID, sequence),
			}
		},
		Observation: func(sourceEventID string, sequence int64) ledger.ObservationRecord {
			return ledger.ObservationRecord{
				Candle: contractCandle(sourceEventID, sequence, ledger.DispositionObserved),
				State:  contractState(sourceEventID, sequence),
			}
		},
		StateContainsMarker: func(state ledger.StateRecord, sourceEventID string) bool {
			return state.LastSourceEventID == sourceEventID
		},
	})
}

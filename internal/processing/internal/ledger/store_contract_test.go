package ledger_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger/storecontract"
)

func contractState(sourceEventID string, sequence int64) ledger.StateRecord {
	return ledger.StateRecord{Key: testSeriesKey, LastSourceEventID: sourceEventID, LastSequenceNumber: sequence}
}

func TestFakeStoreSatisfiesStoreContract(t *testing.T) {
	t.Parallel()

	storecontract.Run(t, func(*testing.T) storecontract.Store { return newFakeStore() }, storecontract.Fixture{
		Key: testSeriesKey,
		Decision: func(sourceEventID string, sequence int64) ledger.DecisionRecord {
			return ledger.DecisionRecord{
				Candle: ledger.CandleRecord{SourceEventID: sourceEventID, SequenceNumber: sequence, Disposition: ledger.DispositionDecided},
				Recommendation: ledger.RecommendationRecord{
					RecommendationID: "rec-" + sourceEventID, EventID: "evt-" + sourceEventID, SourceEventID: sourceEventID,
				},
				State: contractState(sourceEventID, sequence),
			}
		},
		Observation: func(sourceEventID string, sequence int64) ledger.ObservationRecord {
			return ledger.ObservationRecord{
				Candle: ledger.CandleRecord{SourceEventID: sourceEventID, SequenceNumber: sequence, Disposition: ledger.DispositionObserved},
				State:  contractState(sourceEventID, sequence),
			}
		},
	})
}

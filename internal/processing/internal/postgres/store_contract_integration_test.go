package postgres_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger/storecontract"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres/postgrestest"
)

func TestStoreSatisfiesStoreContract(t *testing.T) {
	t.Parallel()

	storecontract.Run(t, func(t *testing.T) storecontract.Store {
		t.Helper()

		database := postgrestest.New(t)

		return database.Store
	}, storecontract.Fixture{
		Key: storeKey,
		Decision: func(sourceEventID string, sequence int64) ledger.DecisionRecord {
			return decision(sourceEventID, "rec-"+sourceEventID, "evt-"+sourceEventID, sequence, `{"v":1}`)
		},
		Observation: func(sourceEventID string, sequence int64) ledger.ObservationRecord {
			return ledger.ObservationRecord{
				Candle: candleRecord(sourceEventID, sequence, ledger.DispositionObserved),
				State:  stateRecord(sourceEventID, sequence, `{"v":1}`),
			}
		},
		StateContainsMarker: func(state ledger.StateRecord, sourceEventID string) bool {
			return state.LastSourceEventID == sourceEventID
		},
	})
}
